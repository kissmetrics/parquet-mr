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
package org.apache.parquet.column.page;

import java.io.IOException;

import org.apache.parquet.bytes.BytesInput;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.column.statistics.Statistics;

/**
 * a writer for all the pages of a given column chunk
 */
public interface PageWriter {

  /**
   * Writes a single <em>already compressed</em> page, bypassing this writer's compressor.
   * <p>
   * This is the sink that {@link #writePage(BytesInput, int, int, Statistics, Encoding, Encoding, Encoding)}
   * delegates to after compressing. It exists so that a page read out of one file can be written
   * into another without a decode/re-encode round trip (see
   * {@link org.apache.parquet.column.page.CopyPageVisitor}).
   * <p>
   * <b>KM extension</b> (not present in Apache Parquet).
   *
   * @param compressedBytes compressed bytes for the page, already encoded with the target codec
   * @param uncompressedSize size of the page when uncompressed
   * @param valueCount number of values in the page
   * @param rowCount the number of rows in that page, or a negative value if unknown. A negative
   *                 rowCount disables column/offset index construction for the whole column chunk,
   *                 mirroring the behaviour of the deprecated
   *                 {@link #writePage(BytesInput, int, Statistics, Encoding, Encoding, Encoding)}.
   * @param statistics statistics for the page
   * @param rlEncoding repetition level encoding
   * @param dlEncoding definition level encoding
   * @param valuesEncoding values encoding
   * @throws IOException if there is an exception while writing page data
   */
  void writeCompressedPage(
      BytesInput compressedBytes, int uncompressedSize, int valueCount, int rowCount,
      Statistics<?> statistics, Encoding rlEncoding, Encoding dlEncoding,
      Encoding valuesEncoding) throws IOException;

  /**
   * writes a single page
   * @param bytesInput the bytes for the page
   * @param valueCount the number of values in that page
   * @param statistics the statistics for that page
   * @param rlEncoding repetition level encoding
   * @param dlEncoding definition level encoding
   * @param valuesEncoding values encoding
   * @throws IOException if there is an exception while writing page data
   * @deprecated will be removed in 2.0.0. This method does not support writing column indexes; Use
   *             {@link #writePage(BytesInput, int, int, Statistics, Encoding, Encoding, Encoding)} instead
   */
  @Deprecated
  void writePage(BytesInput bytesInput, int valueCount, Statistics<?> statistics, Encoding rlEncoding, Encoding dlEncoding, Encoding valuesEncoding) throws IOException;

  /**
   * writes a single page
   * @param bytesInput the bytes for the page
   * @param valueCount the number of values in that page
   * @param rowCount the number of rows in that page
   * @param statistics the statistics for that page
   * @param rlEncoding repetition level encoding
   * @param dlEncoding definition level encoding
   * @param valuesEncoding values encoding
   * @throws IOException
   */
  void writePage(BytesInput bytesInput, int valueCount, int rowCount, Statistics<?> statistics, Encoding rlEncoding, Encoding dlEncoding, Encoding valuesEncoding) throws IOException;

  /**
   * Writes a single <em>already compressed</em> page in the new format, bypassing this writer's
   * compressor. Counterpart of
   * {@link #writeCompressedPage(BytesInput, int, int, int, Statistics, Encoding, Encoding, Encoding)}
   * for V2 pages.
   * <p>
   * <b>KM extension</b> (not present in Apache Parquet).
   *
   * @param rowCount the number of rows in this page
   * @param nullCount the number of null values (out of valueCount)
   * @param valueCount the number of values in that page (there could be multiple values per row for repeated fields)
   * @param repetitionLevels the repetition levels encoded in RLE without any size header
   * @param definitionLevels the definition levels encoded in RLE without any size header
   * @param dataEncoding the encoding for the data
   * @param compressedData compressed data for the page, already encoded with the target codec
   * @param uncompressedSize size of the page when uncompressed
   * @param statistics optional stats for this page
   * @throws IOException if there is an exception while writing page data
   */
  void writeCompressedPageV2(
      int rowCount, int nullCount, int valueCount,
      BytesInput repetitionLevels, BytesInput definitionLevels,
      Encoding dataEncoding, BytesInput compressedData,
      int uncompressedSize, Statistics<?> statistics) throws IOException;

  /**
   * writes a single page in the new format
   * @param rowCount the number of rows in this page
   * @param nullCount the number of null values (out of valueCount)
   * @param valueCount the number of values in that page (there could be multiple values per row for repeated fields)
   * @param repetitionLevels the repetition levels encoded in RLE without any size header
   * @param definitionLevels the definition levels encoded in RLE without any size header
   * @param dataEncoding the encoding for the data
   * @param data the data encoded with dataEncoding
   * @param statistics optional stats for this page
   * @throws IOException if there is an exception while writing page data
   */
  void writePageV2(
      int rowCount, int nullCount, int valueCount,
      BytesInput repetitionLevels, BytesInput definitionLevels,
      Encoding dataEncoding,
      BytesInput data,
      Statistics<?> statistics) throws IOException;

  /**
   * @return the current size used in the memory buffer for that column chunk
   */
  long getMemSize();

  /**
   * @return the allocated size for the buffer ( &gt; getMemSize() )
   */
  long allocatedSize();

  /**
   * writes a dictionary page
   * @param dictionaryPage the dictionary page containing the dictionary data
   * @throws IOException if there was an exception while writing
   */
  void writeDictionaryPage(DictionaryPage dictionaryPage) throws IOException;

  /**
   * Writes an <em>already compressed</em> dictionary page, bypassing this writer's compressor.
   * <p>
   * {@link #writeDictionaryPage} compresses what it is given. A dictionary page read back out of
   * an existing file is already compressed, so routing it through that method would compress it a
   * second time and record the compressed length as the uncompressed length — producing a chunk
   * that fails to decode. Page-copy callers must use this method instead.
   * <p>
   * <b>KM extension</b> (not present in Apache Parquet).
   *
   * @param compressedDictionaryPage the dictionary page, holding compressed bytes and the true
   *                                 uncompressed size
   * @throws IOException if there was an exception while writing
   */
  void writeCompressedDictionaryPage(DictionaryPage compressedDictionaryPage) throws IOException;

  /**
   * @param prefix a prefix header to add at every line
   * @return a string presenting a summary of how memory is used
   */
  String memUsageString(String prefix);

}

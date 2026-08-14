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
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.hadoop.util.CompressionConverter.TransParquetFileReader;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Types;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.apache.parquet.column.ParquetProperties.WriterVersion.PARQUET_1_0;
import static org.apache.parquet.hadoop.CoalesceTestSupport.blockListsFor;
import static org.apache.parquet.hadoop.CoalesceTestSupport.blocksFor;
import static org.apache.parquet.hadoop.CoalesceTestSupport.groupReaderFor;
import static org.apache.parquet.hadoop.CoalesceTestSupport.openReader;
import static org.apache.parquet.hadoop.TestUtils.enforceEmptyDir;
import static org.apache.parquet.hadoop.metadata.CompressionCodecName.GZIP;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class TestParquetFilePageAppender {

  private static final CompressionCodecName CODEC_NAME = GZIP;
  private static final int BLOCK_SIZE = 2048;
  private static final int PAGE_SIZE = 512;

  private final Configuration conf = new Configuration();

  private final MessageType schema = Types.buildMessage()
      .required(PrimitiveTypeName.INT32).named("id")
      .required(PrimitiveTypeName.BINARY)
      .as(LogicalTypeAnnotation.stringType()).named("name")
      .named("AppendTest");

  private final SimpleGroupFactory groupFactory = new SimpleGroupFactory(schema);
  private final List<TransParquetFileReader> openReaders =
      new ArrayList<TransParquetFileReader>();

  private Path testDir;
  private ParquetFilePageAppender pageAppender;

  private Group makeRecord(int id, String name) {
    return groupFactory.newGroup().append("id", id).append("name", name);
  }

  private ParquetWriter<Group> writerFor(Path file, boolean enableDictionary)
      throws IOException {
    return CoalesceTestSupport.writerFor(conf, schema, file, CODEC_NAME,
        BLOCK_SIZE, PAGE_SIZE, enableDictionary, PARQUET_1_0);
  }

  private ParquetWriter<Group> writerFor(Path file) throws IOException {
    return writerFor(file, false);
  }

  private Path appendPages(List<TransParquetFileReader> fileReaders,
                           List<List<BlockMetaData>> blockLists)
      throws IOException {
    Path outputFile = new Path(testDir, "output.parquet");
    ParquetFileWriter fileWriter = new ParquetFileWriter(conf, schema, outputFile);

    fileWriter.start();
    pageAppender.appendPages(fileWriter, fileReaders, blockLists);
    fileWriter.end(Collections.<String, String>emptyMap());

    return outputFile;
  }

  private List<TransParquetFileReader> fileReadersFor(List<Path> files)
      throws IOException {
    List<TransParquetFileReader> fileReaders =
        new ArrayList<TransParquetFileReader>();
    for (Path file : files) {
      TransParquetFileReader reader = openReader(conf, file);
      openReaders.add(reader);
      fileReaders.add(reader);
    }
    return fileReaders;
  }

  @Before
  public void setUp() throws Exception {
    testDir = new Path("target/tests/TestParquetFilePageAppender/");
    enforceEmptyDir(conf, testDir);

    pageAppender = new ParquetFilePageAppender(schema, 2L * BLOCK_SIZE, CODEC_NAME);
  }

  @After
  public void tearDown() throws Exception {
    for (TransParquetFileReader reader : openReaders)
      reader.close();
    openReaders.clear();
    pageAppender.close();
  }

  private void assertNextRecord(ParquetReader<Group> reader, int expectedId,
                                String expectedName) throws IOException {
    Group group = reader.read();
    assertNotNull("missing record " + expectedId, group);
    assertEquals(expectedId, group.getInteger("id", 0));
    assertEquals(expectedName, group.getString("name", 0));
  }

  @Test
  public void testPageWriting() throws IOException {
    Path fragment1 = new Path(testDir, "fragment1.parquet");
    ParquetWriter<Group> recordWriter = writerFor(fragment1);
    recordWriter.write(makeRecord(1, "foo"));
    recordWriter.write(makeRecord(2, "bar"));
    recordWriter.close();

    Path fragment2 = new Path(testDir, "fragment2.parquet");
    recordWriter = writerFor(fragment2);
    recordWriter.write(makeRecord(3, "baz"));
    recordWriter.close();

    Path fragment3 = new Path(testDir, "fragment3.parquet");
    recordWriter = writerFor(fragment3);
    recordWriter.write(makeRecord(4, "quux"));
    recordWriter.write(makeRecord(5, "xy"));
    recordWriter.write(makeRecord(6, "zzy"));
    recordWriter.close();

    List<Path> files = Arrays.asList(fragment1, fragment2, fragment3);
    List<List<BlockMetaData>> blockLists = blockListsFor(conf, files);
    List<TransParquetFileReader> fileReaders = fileReadersFor(files);

    Path outputFile = appendPages(fileReaders, blockLists);

    List<BlockMetaData> blocks = blocksFor(conf, outputFile);
    assertEquals(1, blocks.size());
    assertEquals(6, blocks.get(0).getRowCount());

    ParquetReader<Group> reader = groupReaderFor(conf, outputFile);
    try {
      assertNextRecord(reader, 1, "foo");
      assertNextRecord(reader, 2, "bar");
      assertNextRecord(reader, 3, "baz");
      assertNextRecord(reader, 4, "quux");
      assertNextRecord(reader, 5, "xy");
      assertNextRecord(reader, 6, "zzy");
      assertNull(reader.read());
    } finally {
      reader.close();
    }
  }

  private void writeSpannedFragments(Path fragment1, Path fragment2)
      throws IOException {
    ParquetWriter<Group> recordWriter = writerFor(fragment1);
    for (int i = 0; i < 1000; i++)
      recordWriter.write(makeRecord(i, String.format("Record %d", i)));
    recordWriter.close();

    recordWriter = writerFor(fragment2);
    for (int i = 0; i < 100; i++)
      recordWriter.write(makeRecord(1000 + i, String.format("Another record %d", i)));
    recordWriter.close();
  }

  private void assertSpannedContent(Path outputFile) throws IOException {
    ParquetReader<Group> reader = groupReaderFor(conf, outputFile);
    try {
      for (int i = 0; i < 1000; i++)
        assertNextRecord(reader, i, String.format("Record %d", i));
      for (int i = 0; i < 100; i++)
        assertNextRecord(reader, 1000 + i, String.format("Another record %d", i));
      assertNull(reader.read());
    } finally {
      reader.close();
    }
  }

  private static long rowsIn(List<BlockMetaData> blocks) {
    long rows = 0L;
    for (BlockMetaData block : blocks)
      rows += block.getRowCount();
    return rows;
  }

  /**
   * Every source block here is already bigger (uncompressed) than the appender's
   * row-group target, so no two of them get merged. The point is that content
   * and row counts survive a multi-block append unchanged.
   */
  @Test
  public void testSpannedBlocks() throws Exception {
    Path fragment1 = new Path(testDir, "fragment1.parquet");
    Path fragment2 = new Path(testDir, "fragment2.parquet");
    writeSpannedFragments(fragment1, fragment2);

    List<Path> files = Arrays.asList(fragment1, fragment2);
    List<List<BlockMetaData>> blockLists = blockListsFor(conf, files);
    int sourceBlocks = blockLists.get(0).size() + blockLists.get(1).size();
    assertTrue("fixture should span several source blocks", sourceBlocks > 2);
    // Every block of the first fragment already exceeds the row-group target,
    // so each one closes a row group on its own; the second fragment's single
    // block is then flushed on its own at the end.
    for (BlockMetaData block : blockLists.get(0))
      assertTrue("fixture assumes the first fragment's blocks exceed the target",
          block.getTotalByteSize() > 2L * BLOCK_SIZE);

    Path outputFile = appendPages(fileReadersFor(files), blockLists);

    List<BlockMetaData> blocks = blocksFor(conf, outputFile);
    assertEquals(sourceBlocks, blocks.size());
    assertEquals(1100L, rowsIn(blocks));
    assertSpannedContent(outputFile);
  }

  /**
   * With a row-group target large enough to hold everything, the same source
   * blocks are merged into a single output block. This is the behaviour the
   * coalescer relies on to get rid of block fragments.
   */
  @Test
  public void testBlocksAreMergedWhenTheyFitTheRowGroupTarget() throws Exception {
    pageAppender.close();
    pageAppender = new ParquetFilePageAppender(schema, 1L << 20, CODEC_NAME);

    Path fragment1 = new Path(testDir, "fragment1.parquet");
    Path fragment2 = new Path(testDir, "fragment2.parquet");
    writeSpannedFragments(fragment1, fragment2);

    List<Path> files = Arrays.asList(fragment1, fragment2);
    List<List<BlockMetaData>> blockLists = blockListsFor(conf, files);
    assertTrue("fixture should span several source blocks",
        blockLists.get(0).size() + blockLists.get(1).size() > 2);

    Path outputFile = appendPages(fileReadersFor(files), blockLists);

    List<BlockMetaData> blocks = blocksFor(conf, outputFile);
    assertEquals(1, blocks.size());
    assertEquals(1100L, rowsIn(blocks));
    assertSpannedContent(outputFile);
  }

  @Test(expected = IllegalArgumentException.class)
  public void testDictionaryChunks() throws Exception {
    Path dictionaryFile = new Path(testDir, "foo.parquet");
    ParquetWriter<Group> recordWriter = writerFor(dictionaryFile, true);
    recordWriter.write(makeRecord(123, "abc"));
    recordWriter.write(makeRecord(456, "abc"));
    recordWriter.close();

    List<Path> files = Collections.singletonList(dictionaryFile);
    List<List<BlockMetaData>> blockLists = blockListsFor(conf, files);
    List<TransParquetFileReader> fileReaders = fileReadersFor(files);

    appendPages(fileReaders, blockLists);
  }
}

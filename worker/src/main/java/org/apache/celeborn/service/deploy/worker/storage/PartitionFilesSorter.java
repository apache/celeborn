/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.celeborn.service.deploy.worker.storage;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.collect.MapMaker;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.CompositeByteBuf;
import org.apache.commons.io.IOUtils;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.celeborn.common.CelebornConf;
import org.apache.celeborn.common.meta.*;
import org.apache.celeborn.common.metrics.source.AbstractSource;
import org.apache.celeborn.common.protocol.StorageInfo;
import org.apache.celeborn.common.unsafe.Platform;
import org.apache.celeborn.common.util.*;
import org.apache.celeborn.common.util.ShuffleBlockInfoUtils.ShuffleBlockInfo;
import org.apache.celeborn.service.deploy.worker.ShuffleRecoverHelper;
import org.apache.celeborn.service.deploy.worker.WorkerSource;
import org.apache.celeborn.service.deploy.worker.memory.MemoryManager;
import org.apache.celeborn.service.deploy.worker.shuffledb.DB;
import org.apache.celeborn.service.deploy.worker.shuffledb.DBBackend;
import org.apache.celeborn.service.deploy.worker.shuffledb.DBIterator;
import org.apache.celeborn.service.deploy.worker.shuffledb.DBProvider;
import org.apache.celeborn.service.deploy.worker.shuffledb.StoreVersion;

public class PartitionFilesSorter extends ShuffleRecoverHelper {
  private static final Logger logger = LoggerFactory.getLogger(PartitionFilesSorter.class);

  private static final StoreVersion CURRENT_VERSION = new StoreVersion(1, 0);
  private static final String RECOVERY_SORTED_FILES_FILE_NAME_PREFIX = "sortedFiles";
  private File recoverFile;
  private volatile boolean shutdown = false;
  private final ConcurrentHashMap<String, Set<String>> sortedShuffleFiles =
      JavaUtils.newConcurrentHashMap();
  private final ConcurrentHashMap<String, Set<String>> sortingShuffleFiles =
      JavaUtils.newConcurrentHashMap();
  private final Cache<DiskFileInfo, Map<Integer, List<ShuffleBlockInfo>>> indexCache;
  private final Map<String, Set<DiskFileInfo>> cachedFiles = JavaUtils.newConcurrentHashMap();

  private final LinkedBlockingQueue<FileSorter> shuffleSortTaskDeque = new LinkedBlockingQueue<>();
  @VisibleForTesting final PartitionFilesCleaner cleaner;

  private final AtomicInteger sortedFileCount = new AtomicInteger();
  private final AtomicLong sortedFilesSize = new AtomicLong();
  protected final long sortTimeout;
  protected final long shuffleChunkSize;
  protected final double compactionFactor;
  protected final boolean prefetchEnabled;
  protected final long reservedMemoryPerPartition;
  private final long partitionSorterShutdownAwaitTime;
  private final long sortTimeLogThreshold;
  private DB sortedFilesDb;

  protected final AbstractSource source;

  private final ExecutorService fileSorterExecutors;
  private final ExecutorService fileSorterSchedulerThread;

  public PartitionFilesSorter(
      MemoryManager memoryManager, CelebornConf conf, AbstractSource source) {
    this.sortTimeout = conf.workerPartitionSorterSortPartitionTimeout();
    this.shuffleChunkSize = conf.shuffleChunkSize();
    this.compactionFactor = conf.workerPartitionSorterShuffleBlockCompactionFactor();
    this.prefetchEnabled = conf.workerPartitionSorterPrefetchEnabled();
    this.reservedMemoryPerPartition = conf.workerPartitionSorterReservedMemoryPerPartition();
    this.partitionSorterShutdownAwaitTime =
        conf.workerGracefulShutdownPartitionSorterCloseAwaitTimeMs();
    this.sortTimeLogThreshold = conf.workerPartitionSorterSortTimeLogThreshold();
    long indexCacheMaxWeight = conf.workerPartitionSorterIndexCacheMaxWeight();
    this.source = source;
    this.cleaner = new PartitionFilesCleaner(this);
    boolean gracefulShutdown = conf.workerGracefulShutdown();
    // Assume a chunk won't be larger than 2GB
    // ShuffleClient can fetch shuffle data from a restarted worker only
    // when the worker's fetching port is stable and enables graceful shutdown.
    if (gracefulShutdown) {
      try {
        String recoverPath = conf.workerGracefulShutdownRecoverPath();
        DBBackend dbBackend = DBBackend.byName(conf.workerGracefulShutdownRecoverDbBackend());
        String recoverySortedFilesFileName =
            dbBackend.fileName(RECOVERY_SORTED_FILES_FILE_NAME_PREFIX);
        this.recoverFile = new File(recoverPath, recoverySortedFilesFileName);
        this.sortedFilesDb =
            DBProvider.initDB(dbBackend, recoverFile, CURRENT_VERSION, source, conf);
        reloadAndCleanSortedShuffleFiles(this.sortedFilesDb);
      } catch (Exception e) {
        throw new IllegalStateException(
            "Failed to reload DB for sorted shuffle files from: " + recoverFile, e);
      }
    } else {
      this.sortedFilesDb = null;
    }

    fileSorterExecutors =
        ThreadUtils.newDaemonCachedThreadPool(
            "worker-file-sorter-executor", conf.workerPartitionSorterThreads(), 120);

    indexCache =
        CacheBuilder.newBuilder()
            // A new reservation can reuse a file name. Cache by the original file's identity
            // without keeping a released file alive until the whole shuffle expires.
            .weakKeys()
            .concurrencyLevel(conf.workerPartitionSorterThreads())
            .expireAfterAccess(conf.workerPartitionSorterIndexExpire(), TimeUnit.MILLISECONDS)
            .maximumWeight(indexCacheMaxWeight)
            .weigher(
                (key, cache) ->
                    ((Map<Integer, List<ShuffleBlockInfo>>) cache)
                        .values().stream().mapToInt(List::size).sum())
            .recordStats()
            .build();
    source.addGauge(WorkerSource.SORTER_CACHE_HIT_RATE(), () -> indexCache.stats().hitRate());

    fileSorterSchedulerThread =
        ThreadUtils.newDaemonSingleThreadExecutor("worker-file-sorter-scheduler");
    fileSorterSchedulerThread.submit(
        () -> {
          try {
            while (!shutdown) {
              FileSorter task = shuffleSortTaskDeque.take();
              if (task.isPrefetch) {
                memoryManager.reserveSortMemory(reservedMemoryPerPartition);
                while (!memoryManager.sortMemoryReady()) {
                  Thread.sleep(20);
                }
              }
              fileSorterExecutors.submit(
                  () -> {
                    try {
                      task.sort();
                    } finally {
                      if (task.isPrefetch) {
                        memoryManager.releaseSortMemory(reservedMemoryPerPartition);
                      }
                    }
                  });
            }
          } catch (InterruptedException e) {
            logger.warn("Sort scheduler thread is shutting down, detail: ", e);
          }
        });
  }

  public int getPendingSortTaskCount() {
    return shuffleSortTaskDeque.size();
  }

  public int getSortingCount() {
    return sortingShuffleFiles.values().stream().map(Set::size).reduce(Integer::sum).orElse(0);
  }

  public int getSortedCount() {
    return sortedFileCount.get();
  }

  public long getSortedSize() {
    return sortedFilesSize.get();
  }

  // return the sorted FileInfo.
  // 1. If the sorted file is not generated, it adds the FileSorter task to the sorting queue and
  //    synchronously waits for the sorted FileInfo.
  // 2. If the FileSorter task is already in the sorting queue but the sorted file has not been
  //    generated, it awaits until a timeout occurs (default 220 seconds).
  // 3. If the sorted file is generated, it returns the sorted FileInfo.
  // This method will generate temporary file info for this shuffle read
  public FileInfo getSortedFileInfo(
      String shuffleKey, String fileName, FileInfo fileInfo, int startMapIndex, int endMapIndex)
      throws IOException {
    if (fileInfo instanceof MemoryFileInfo) {
      MemoryFileInfo memoryFileInfo = ((MemoryFileInfo) fileInfo);
      // Hold the sort lock from sorting through building the range target so that expiry
      // cleanup (releaseMemoryBuffers) cannot release the origin and sorted buffers in the
      // middle of a sorted read: either the target is fully built and owns its retained
      // references, or cleanup runs first and this fails with a clear error.
      synchronized (((ReduceFileMeta) memoryFileInfo.getFileMeta()).getSorted()) {
        sortMemoryShuffleFile(memoryFileInfo);
        CompositeByteBuf sortedBuffer = memoryFileInfo.getSortedBuffer();
        if (sortedBuffer == null) {
          throw new IllegalStateException(
              "Memory file " + memoryFileInfo + " has been cleaned up, cannot serve sorted read");
        }
        Map<Integer, List<ShuffleBlockInfo>> indexesMap = memoryFileInfo.getSortedIndexes();

        ReduceFileMeta reduceFileMeta =
            new ReduceFileMeta(
                ShuffleBlockInfoUtils.getChunkOffsetsFromShuffleBlockInfos(
                    startMapIndex, endMapIndex, shuffleChunkSize, indexesMap, true),
                shuffleChunkSize);
        CompositeByteBuf targetBuffer =
            MemoryManager.instance()
                .getStorageByteBufAllocator()
                .compositeBuffer(Integer.MAX_VALUE);
        boolean success = false;
        try {
          ShuffleBlockInfoUtils.sliceSortedBufferByMapRange(
              startMapIndex, endMapIndex, indexesMap, sortedBuffer, targetBuffer, shuffleChunkSize);
          MemoryFileInfo sortedFileInfo =
              new MemoryFileInfo(
                  memoryFileInfo.getUserIdentifier(),
                  memoryFileInfo.isPartitionSplitEnabled(),
                  reduceFileMeta,
                  targetBuffer);
          success = true;
          return sortedFileInfo;
        } finally {
          if (!success) {
            targetBuffer.release();
          }
        }
      }
    } else {
      DiskFileInfo diskFileInfo = ((DiskFileInfo) fileInfo);
      String fileId = shuffleKey + "-" + fileName;
      Set<String> sorted =
          sortedShuffleFiles.computeIfAbsent(shuffleKey, v -> ConcurrentHashMap.newKeySet());
      Set<String> sorting =
          sortingShuffleFiles.computeIfAbsent(shuffleKey, v -> ConcurrentHashMap.newKeySet());

      boolean fileSorting = true;
      synchronized (sorting) {
        if (isSorted(diskFileInfo, sorted, fileId)) {
          fileSorting = false;
        } else if (!sorting.contains(fileId)) {
          try {
            FileSorter fileSorter = new FileSorter(diskFileInfo, fileId, shuffleKey);
            sorting.add(fileId);
            logger.debug(
                "Adding sorter to sort queue shuffle key {}, file name {}", shuffleKey, fileName);
            shuffleSortTaskDeque.put(fileSorter);
          } catch (InterruptedException e) {
            logger.error(
                "Sorter scheduler thread is interrupted means worker is shutting down.", e);
            throw new IOException(
                "Sort scheduler thread is interrupted means worker is shutting down.", e);
          } catch (IOException e) {
            logger.error("File sorter access DFS failed.", e);
            throw new IOException("File sorter access DFS failed.", e);
          }
        }
      }

      if (fileSorting) {
        long sortStartTime = System.currentTimeMillis();
        while (!isSorted(diskFileInfo, sorted, fileId)) {
          if (sorting.contains(fileId)) {
            try {
              Thread.sleep(50);
              if (System.currentTimeMillis() - sortStartTime > sortTimeout) {
                String msg =
                    String.format(
                        "Sorting file %s path %s length %s timeout after %dms",
                        fileId,
                        diskFileInfo.getFilePath(),
                        diskFileInfo.getFileLength(),
                        sortTimeout);
                logger.error(msg);
                throw new IOException(msg);
              }
            } catch (InterruptedException e) {
              logger.error(
                  "Sorter scheduler thread is interrupted means worker is shutting down.", e);
              throw new IOException(
                  "Sorter scheduler thread is interrupted means worker is shutting down.", e);
            }
          } else if (!isSorted(diskFileInfo, sorted, fileId)) {
            // The sorter can finish between checking the result and checking the queue.
            logger.debug(
                "Sorting shuffle file for {} {} failed.", shuffleKey, diskFileInfo.getFilePath());
            throw new IOException(
                "Sorting shuffle file for "
                    + shuffleKey
                    + " "
                    + diskFileInfo.getFilePath()
                    + " failed.");
          }
        }
      }

      return resolve(shuffleKey, diskFileInfo, startMapIndex, endMapIndex);
    }
  }

  private static boolean isSorted(DiskFileInfo file, Set<String> sorted, String fileId) {
    // A local name may refer to a previous writer, even in the sorter's checkpoint.
    // Only sorting this file or recovering its verified sorted pair sets this flag.
    return file.isDFS() ? sorted.contains(fileId) : file.getReduceFileMeta().getSorted().get();
  }

  public static void sortMemoryShuffleFile(MemoryFileInfo memoryFileInfo) {
    ReduceFileMeta reduceFileMeta = ((ReduceFileMeta) memoryFileInfo.getFileMeta());
    synchronized (reduceFileMeta.getSorted()) {
      if (!reduceFileMeta.getSorted().get()) {
        CompositeByteBuf originBuffer = memoryFileInfo.getBuffer();
        if (originBuffer == null) {
          // releaseMemoryBuffers cleaned the file up before this sort started.
          throw new IllegalStateException(
              "Memory file " + memoryFileInfo + " has been cleaned up, cannot sort");
        }
        Map<Integer, List<ShuffleBlockInfo>> blocksMap = new TreeMap<>();
        int originReaderIndex = originBuffer.readerIndex();
        int originWriterIndex = originBuffer.writerIndex();
        int bufLength = originBuffer.readableBytes();
        int index = 0;
        ByteBuffer headerBuf = ByteBuffer.allocate(16);

        try {
          while (index != bufLength) {
            headerBuf.rewind();
            originBuffer.readerIndex(index);
            originBuffer.readBytes(headerBuf);
            byte[] batchHeader = headerBuf.array();
            int mapId = Platform.getInt(batchHeader, Platform.BYTE_ARRAY_OFFSET);
            int compressedSize = Platform.getInt(batchHeader, Platform.BYTE_ARRAY_OFFSET + 12);
            ShuffleBlockInfo shuffleBlockInfo = new ShuffleBlockInfo();
            shuffleBlockInfo.offset = index;
            shuffleBlockInfo.length = 16L + compressedSize;
            List<ShuffleBlockInfo> singleMapIdShuffleBlockList =
                blocksMap.computeIfAbsent(mapId, v -> new ArrayList<>());
            singleMapIdShuffleBlockList.add(shuffleBlockInfo);
            index += 16 + compressedSize;
          }
        } finally {
          originBuffer.setIndex(originReaderIndex, originWriterIndex);
        }

        // Do not consolidate the sorted buffer to avoid copying the origin buffer.
        CompositeByteBuf sortedBuffer =
            MemoryManager.instance()
                .getStorageByteBufAllocator()
                .compositeBuffer(Integer.MAX_VALUE - 1);
        boolean success = false;
        try {
          Map<Integer, List<ShuffleBlockInfo>> sortedBlocks = new TreeMap<>();
          int sortedBufferIndex = 0;
          for (Map.Entry<Integer, List<ShuffleBlockInfo>> entry : blocksMap.entrySet()) {
            int mapId = entry.getKey();
            List<ShuffleBlockInfo> blockInfos = entry.getValue();
            List<ShuffleBlockInfo> sortedMapBlocks = new ArrayList<>(blockInfos.size());
            sortedBlocks.put(mapId, sortedMapBlocks);
            for (ShuffleBlockInfo blockInfo : blockInfos) {
              int offset = (int) blockInfo.offset;
              int length = (int) blockInfo.length;
              ByteBuf slice = originBuffer.retainedSlice(offset, length);
              sortedBuffer.addComponent(true, slice);
              ShuffleBlockInfo shuffleBlockInfo = new ShuffleBlockInfo();
              shuffleBlockInfo.offset = sortedBufferIndex;
              shuffleBlockInfo.length = blockInfo.length;
              sortedBufferIndex += (int) blockInfo.length;
              sortedMapBlocks.add(shuffleBlockInfo);
            }
          }
          memoryFileInfo.setSortedBuffer(sortedBuffer);
          memoryFileInfo.setSortedIndexes(sortedBlocks);
          reduceFileMeta.setSorted();
          success = true;
        } finally {
          if (!success) {
            sortedBuffer.release();
          }
        }
      }
    }
  }

  public void cleanup(HashSet<String> expiredShuffleKeys) {
    for (String expiredShuffleKey : expiredShuffleKeys) {
      sortingShuffleFiles.remove(expiredShuffleKey);
      deleteSortedShuffleFiles(expiredShuffleKey);
      Set<DiskFileInfo> expiredFiles = cachedFiles.remove(expiredShuffleKey);
      if (expiredFiles != null) {
        indexCache.invalidateAll(expiredFiles);
      }
    }
  }

  public void close(int exitKind) {
    logger.info("Closing {}", this.getClass().getSimpleName());
    shutdown = true;
    if (exitKind == CelebornExitKind.WORKER_GRACEFUL_SHUTDOWN()) {
      long start = System.currentTimeMillis();
      try {
        fileSorterExecutors.shutdown();
        fileSorterExecutors.awaitTermination(
            partitionSorterShutdownAwaitTime, TimeUnit.MILLISECONDS);
        if (!fileSorterExecutors.isShutdown()) {
          fileSorterExecutors.shutdownNow();
        }
      } catch (InterruptedException e) {
        logger.error("Await partition sorter executor shutdown catch exception: ", e);
      }
      if (sortedFilesDb != null) {
        try {
          updateSortedShuffleFilesInDB();
          sortedFilesDb.close();
        } catch (IOException e) {
          logger.error("Store recover data to DB failed.", e);
        }
      }
      long end = System.currentTimeMillis();
      logger.info("Await partition sorter executor complete cost {}ms", end - start);
    } else {
      fileSorterSchedulerThread.shutdownNow();
      fileSorterExecutors.shutdownNow();
      if (sortedFilesDb != null) {
        try {
          sortedFilesDb.close();
          recoverFile.delete();
        } catch (IOException e) {
          logger.error("Clean DB failed.", e);
        }
      }
    }
    cleaner.close();
    indexCache.invalidateAll();
  }

  private void reloadAndCleanSortedShuffleFiles(DB db) {
    if (db != null) {
      DBIterator itr = db.iterator();
      itr.seek(SHUFFLE_KEY_PREFIX.getBytes(StandardCharsets.UTF_8));
      while (itr.hasNext()) {
        Map.Entry<byte[], byte[]> entry = itr.next();
        String key = new String(entry.getKey(), StandardCharsets.UTF_8);
        if (key.startsWith(SHUFFLE_KEY_PREFIX)) {
          String shuffleKey = parseDbShuffleKey(key);
          try {
            if (Utils.parseShuffleKeyForCleanup(shuffleKey).isDefined()) {
              Set<String> sortedFiles = PbSerDeUtils.fromPbSortedShuffleFileSet(entry.getValue());
              logger.debug("Reload DB: {} -> {}", shuffleKey, sortedFiles);
              sortedShuffleFiles.put(shuffleKey, sortedFiles);
            } else {
              logger.warn(
                  "Skipping a sorted shuffle checkpoint with an invalid storage identifier.");
            }
            db.delete(entry.getKey());
          } catch (Exception exception) {
            logger.error("Reload DB: {} failed.", shuffleKey, exception);
          }
        }
      }
    }
  }

  @VisibleForTesting
  public void updateSortedShuffleFilesInDB() {
    for (String shuffleKey : sortedShuffleFiles.keySet()) {
      try {
        sortedFilesDb.put(
            dbShuffleKey(shuffleKey),
            PbSerDeUtils.toPbSortedShuffleFileSet(sortedShuffleFiles.get(shuffleKey)));
        logger.debug("Update DB: {} -> {}", shuffleKey, sortedShuffleFiles.get(shuffleKey));
      } catch (Exception exception) {
        logger.error("Update DB: {} failed.", shuffleKey, exception);
      }
    }
  }

  @VisibleForTesting
  public void initSortedShuffleFiles(String shuffleKey) {
    sortedShuffleFiles.computeIfAbsent(shuffleKey, v -> ConcurrentHashMap.newKeySet());
  }

  @VisibleForTesting
  public void updateSortedShuffleFiles(String shuffleKey, String fileId, long fileLength) {
    Set<String> shuffleFiles = sortedShuffleFiles.get(shuffleKey);
    if (shuffleFiles != null) {
      shuffleFiles.add(fileId);
    }
    sortedFileCount.incrementAndGet();
    sortedFilesSize.addAndGet(fileLength);
  }

  @VisibleForTesting
  public void deleteSortedShuffleFiles(String expiredShuffleKey) {
    sortedShuffleFiles.remove(expiredShuffleKey);
  }

  @VisibleForTesting
  public Set<String> getSortedShuffleFiles(String shuffleKey) {
    return sortedShuffleFiles.get(shuffleKey);
  }

  private static FileChannel createSortOutput(DiskFileInfo info, String path) throws IOException {
    java.nio.file.Path file = Paths.get(path);
    FileChannelUtils.checkShuffleDirectory(info.getLocalStorageRoot(), file);
    // A previous sort may have left an output behind. Never open it for writing.
    if (Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)) {
      Files.delete(file);
    }
    return FileChannel.open(file, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
  }

  private void writeIndex(Map<Integer, List<ShuffleBlockInfo>> indexMap, DiskFileInfo fileInfo)
      throws IOException {
    String indexFilePath = fileInfo.getIndexPath();
    FSDataOutputStream dfsIndexOutput = null;
    if (fileInfo.isDFS()) {
      StorageInfo.Type storageType = StorageInfo.Type.HDFS;
      if (Utils.isS3Path(indexFilePath)) {
        storageType = StorageInfo.Type.S3;
      } else if (Utils.isOssPath(indexFilePath)) {
        storageType = StorageInfo.Type.OSS;
      }
      FileSystem hadoopFs = StorageManager.hadoopFs().get(storageType);
      // If the index file exists, it will be overwritten.
      // So there is no need to check its existence.
      dfsIndexOutput = hadoopFs.create(new Path(indexFilePath));
    }

    int indexSize = 0;
    for (Map.Entry<Integer, List<ShuffleBlockInfo>> entry : indexMap.entrySet()) {
      indexSize += 8;
      indexSize += entry.getValue().size() * 16;
    }

    ByteBuffer indexBuf = ByteBuffer.allocate(indexSize);
    for (Map.Entry<Integer, List<ShuffleBlockInfo>> entry : indexMap.entrySet()) {
      int mapId = entry.getKey();
      List<ShuffleBlockInfo> list = entry.getValue();
      indexBuf.putInt(mapId);
      indexBuf.putInt(list.size());
      list.forEach(
          info -> {
            indexBuf.putLong(info.offset);
            indexBuf.putLong(info.length);
          });
    }

    indexBuf.flip();
    if (fileInfo.isDFS()) {
      // Direct byte buffer has no array, so can not invoke indexBuf.array() here.
      byte[] tmpBuf = new byte[indexSize];
      indexBuf.get(tmpBuf);
      dfsIndexOutput.write(tmpBuf);
      dfsIndexOutput.close();
    } else {
      try (FileChannel indexFileChannel = createSortOutput(fileInfo, indexFilePath)) {
        while (indexBuf.hasRemaining()) {
          indexFileChannel.write(indexBuf);
        }
      }
    }
  }

  protected void readStreamFully(FSDataInputStream stream, ByteBuffer buffer, String path)
      throws IOException {
    DfsStreamUtils.readFully(stream, buffer, path);
  }

  protected void readChannelFully(FileChannel channel, ByteBuffer buffer, String path)
      throws IOException {
    while (buffer.hasRemaining()) {
      if (-1 == channel.read(buffer)) {
        throw new IOException(
            "Unexpected EOF, file name : "
                + path
                + " position :"
                + channel.position()
                + " buffer size :"
                + buffer.limit());
      }
    }
  }

  private long transferStreamFully(
      FSDataInputStream origin, FSDataOutputStream sorted, long offset, long length)
      throws IOException {
    // Worker read a shuffle block whose size is 256K by default.
    // So there is no need to worry about integer overflow.
    byte[] buffer = new byte[Math.toIntExact(length)];
    origin.readFully(offset, buffer);
    sorted.write(buffer);
    return length;
  }

  private long transferChannelFully(
      FileChannel originChannel, FileChannel targetChannel, long offset, long length)
      throws IOException {
    long transferredSize = 0;
    while (transferredSize != length) {
      transferredSize +=
          originChannel.transferTo(
              offset + transferredSize, length - transferredSize, targetChannel);
    }
    return transferredSize;
  }

  private DiskFileInfo resolve(
      String shuffleKey, DiskFileInfo fileInfo, int startMapIndex, int endMapIndex)
      throws IOException {
    String indexFilePath = fileInfo.getIndexPath();
    Map<Integer, List<ShuffleBlockInfo>> indexMap;
    try {
      indexMap =
          indexCache.get(
              fileInfo,
              () -> {
                FileChannel indexChannel = null;
                FSDataInputStream dfsIndexStream = null;
                boolean isDfs =
                    Utils.isHdfsPath(indexFilePath)
                        || Utils.isS3Path(indexFilePath)
                        || Utils.isOssPath(indexFilePath);
                int indexSize;
                try {
                  if (isDfs) {
                    StorageInfo.Type storageType = StorageInfo.Type.HDFS;
                    if (Utils.isS3Path(indexFilePath)) {
                      storageType = StorageInfo.Type.S3;
                    } else if (Utils.isOssPath(indexFilePath)) {
                      storageType = StorageInfo.Type.OSS;
                    }
                    FileSystem hadoopFs = StorageManager.hadoopFs().get(storageType);
                    dfsIndexStream = hadoopFs.open(new Path(indexFilePath));
                    indexSize = (int) hadoopFs.getFileStatus(new Path(indexFilePath)).getLen();
                  } else {
                    indexChannel =
                        FileChannelUtils.openReadableFileChannel(
                            indexFilePath, fileInfo.getLocalStorageRoot());
                    indexSize = (int) indexChannel.size();
                  }
                  ByteBuffer indexBuf = ByteBuffer.allocate(indexSize);
                  if (isDfs) {
                    readStreamFully(dfsIndexStream, indexBuf, indexFilePath);
                  } else {
                    readChannelFully(indexChannel, indexBuf, indexFilePath);
                  }
                  indexBuf.rewind();
                  Map<Integer, List<ShuffleBlockInfo>> tIndexMap =
                      ShuffleBlockInfoUtils.parseShuffleBlockInfosFromByteBuffer(indexBuf);
                  // Recovered local files have no live writer reservation. Validate the full
                  // index before caching it, even when the first request is for a map range.
                  if (!isDfs && !(fileInfo instanceof LocalFileReservation)) {
                    checkRecoveredIndex(tIndexMap, fileInfo.getFileLength());
                  }
                  cachedFiles
                      .computeIfAbsent(
                          shuffleKey,
                          v -> Collections.newSetFromMap(new MapMaker().weakKeys().makeMap()))
                      .add(fileInfo);
                  return tIndexMap;
                } catch (Exception e) {
                  logger.error(
                      "Read sorted shuffle file index " + indexFilePath + " error, detail: ", e);
                  throw new IOException("Read sorted shuffle file index failed.", e);
                } finally {
                  IOUtils.closeQuietly(indexChannel, null);
                  IOUtils.closeQuietly(dfsIndexStream, null);
                }
              });
    } catch (ExecutionException e) {
      throw new IOException("Read sorted shuffle file index failed.", e);
    }
    ReduceFileMeta reduceFileMeta =
        new ReduceFileMeta(
            ShuffleBlockInfoUtils.getChunkOffsetsFromShuffleBlockInfos(
                startMapIndex, endMapIndex, shuffleChunkSize, indexMap, false),
            shuffleChunkSize);
    DiskFileInfo sorted =
        new DiskFileInfo(fileInfo.getUserIdentifier(), reduceFileMeta, fileInfo.getSortedPath());
    sorted.setLocalStorageRoot(fileInfo.getLocalStorageRoot());
    return sorted;
  }

  private static void checkRecoveredIndex(
      Map<Integer, List<ShuffleBlockInfo>> index, long fileLength) throws IOException {
    // The sorter writes contiguous blocks in map ID order, but serializes a hash map.
    List<Integer> mapIds = new ArrayList<>(index.keySet());
    mapIds.sort(null);
    long offset = 0;
    for (Integer mapId : mapIds) {
      for (ShuffleBlockInfo block : index.get(mapId)) {
        if (block.offset != offset || block.length <= 0 || block.length > fileLength - offset) {
          throw new IOException("Invalid sorted shuffle block at offset " + offset);
        }
        offset += block.length;
      }
    }
    if (offset != fileLength) {
      throw new IOException("Sorted index covers " + offset + " of " + fileLength + " bytes");
    }
  }

  class FileSorter {
    private final String originFilePath;
    private final String sortedFilePath;
    private final String indexFilePath;
    private final long originFileLen;
    private final String fileId;
    private final String shuffleKey;
    private final boolean isHdfs;
    private final boolean isS3;
    private final boolean isOss;
    private final boolean isDfs;
    private final boolean isPrefetch;
    private final DiskFileInfo originFileInfo;

    private FSDataInputStream dfsOriginInput = null;
    private FSDataOutputStream dfsSortedOutput = null;
    private FileChannel originFileChannel = null;
    private FileChannel sortedFileChannel = null;
    private FileSystem hadoopFs;

    FileSorter(DiskFileInfo fileInfo, String fileId, String shuffleKey) throws IOException {
      this.originFileInfo = fileInfo;
      this.originFilePath = fileInfo.getFilePath();
      this.sortedFilePath = Utils.getSortedFilePath(originFilePath);
      this.isHdfs = fileInfo.isHdfs();
      this.isS3 = fileInfo.isS3();
      this.isOss = fileInfo.isOSS();
      this.isDfs = isHdfs || isS3 || isOss;
      this.isPrefetch = !isDfs && prefetchEnabled;
      this.originFileLen = fileInfo.getFileLength();
      this.fileId = fileId;
      this.shuffleKey = shuffleKey;
      this.indexFilePath = Utils.getIndexFilePath(originFilePath);
      if (isDfs) {
        StorageInfo.Type storageType = StorageInfo.Type.HDFS;
        if (Utils.isS3Path(indexFilePath)) {
          storageType = StorageInfo.Type.S3;
        } else if (Utils.isOssPath(indexFilePath)) {
          storageType = StorageInfo.Type.OSS;
        }
        this.hadoopFs = StorageManager.hadoopFs().get(storageType);
        if (hadoopFs.exists(fileInfo.getDfsSortedPath())) {
          hadoopFs.delete(fileInfo.getDfsSortedPath(), false);
        }
        if (hadoopFs.exists(fileInfo.getDfsIndexPath())) {
          hadoopFs.delete(fileInfo.getDfsIndexPath(), false);
        }
      }
    }

    public void sort() {
      source.startTimer(WorkerSource.SORT_TIME(), fileId);
      long sortStartTime = -1;
      if (sortTimeLogThreshold > 0) {
        sortStartTime = System.nanoTime();
      }

      try {
        initializeFiles();

        Map<Integer, List<ShuffleBlockInfo>> originShuffleBlockInfos = new TreeMap<>();
        Map<Integer, List<ShuffleBlockInfo>> sortedBlockInfoMap = new HashMap<>();

        int batchHeaderLen = 16;
        ByteBuffer headerBuf = ByteBuffer.allocate(batchHeaderLen);
        ByteBuffer paddingBuf =
            isPrefetch ? ByteBuffer.allocateDirect((int) reservedMemoryPerPartition) : null;

        long index = 0;
        while (index != originFileLen) {
          long blockStartIndex = index;
          readBufferFully(headerBuf);
          byte[] batchHeader = headerBuf.array();
          headerBuf.rewind();

          int mapId = Platform.getInt(batchHeader, Platform.BYTE_ARRAY_OFFSET);
          final int compressedSize = Platform.getInt(batchHeader, Platform.BYTE_ARRAY_OFFSET + 12);

          List<ShuffleBlockInfo> singleMapIdShuffleBlockList =
              originShuffleBlockInfos.computeIfAbsent(mapId, v -> new ArrayList<>());
          ShuffleBlockInfo blockInfo = new ShuffleBlockInfo();
          blockInfo.offset = blockStartIndex;
          blockInfo.length = compressedSize + 16L;
          singleMapIdShuffleBlockList.add(blockInfo);

          index += batchHeaderLen + compressedSize;
          readBufferBySize(paddingBuf, compressedSize);
        }

        long fileIndex = 0;
        for (Map.Entry<Integer, List<ShuffleBlockInfo>> originBlockInfoEntry :
            originShuffleBlockInfos.entrySet()) {
          int mapId = originBlockInfoEntry.getKey();
          List<ShuffleBlockInfo> originShuffleBlocks = originBlockInfoEntry.getValue();
          List<ShuffleBlockInfo> sortedShuffleBlocks = new ArrayList<>();
          for (ShuffleBlockInfo blockInfo : originShuffleBlocks) {
            long offset = blockInfo.offset;
            long length = blockInfo.length;
            // Combine multiple small `ShuffleBlockInfo` for same mapId such that size of compacted
            // `ShuffleBlockInfo` does not exceed `compactionFactor` * `shuffleChunkSize`
            boolean shuffleBlockCompacted = false;
            if (!sortedShuffleBlocks.isEmpty()) {
              ShuffleBlockInfo lastShuffleBlock =
                  sortedShuffleBlocks.get(sortedShuffleBlocks.size() - 1);
              if (lastShuffleBlock.length + length <= compactionFactor * shuffleChunkSize) {
                lastShuffleBlock.length += length;
                shuffleBlockCompacted = true;
              }
            }
            if (!shuffleBlockCompacted) {
              ShuffleBlockInfo sortedBlock = new ShuffleBlockInfo();
              sortedBlock.offset = fileIndex;
              sortedBlock.length = length;
              sortedShuffleBlocks.add(sortedBlock);
            }
            fileIndex += transferBlock(offset, length);
          }
          sortedBlockInfoMap.put(mapId, sortedShuffleBlocks);
        }

        writeIndex(sortedBlockInfoMap, originFileInfo);
        updateSortedShuffleFiles(shuffleKey, fileId, originFileLen);
        originFileInfo.getReduceFileMeta().setSorted();
        cleaner.add(this);
        logger.debug("sort complete for {} {}", shuffleKey, originFilePath);
      } catch (Exception e) {
        logger.error(
            "Sorting shuffle file for " + fileId + " " + originFilePath + " failed, detail: ", e);
      } finally {
        closeFiles();
        Set<String> sorting = sortingShuffleFiles.get(shuffleKey);
        synchronized (sorting) {
          sorting.remove(fileId);
        }
      }
      if (sortTimeLogThreshold > 0) {
        long sortDuration = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - sortStartTime);
        if (sortDuration > sortTimeLogThreshold) {
          logger.info(
              "File sorting took {}ms for fileId: {}, shuffleKey: {}, originFilePath: {}, originFileLen: {}",
              sortDuration,
              fileId,
              shuffleKey,
              originFilePath,
              originFileLen);
        }
      }
      source.stopTimer(WorkerSource.SORT_TIME(), fileId);
    }

    public String getShuffleKey() {
      return shuffleKey;
    }

    public FileInfo getOriginFileInfo() {
      return originFileInfo;
    }

    private void initializeFiles() throws IOException {
      if (isDfs) {
        dfsOriginInput = hadoopFs.open(new Path(originFilePath));
        dfsSortedOutput = hadoopFs.create(new Path(sortedFilePath), true, 256 * 1024);
      } else {
        originFileChannel =
            FileChannelUtils.openReadableFileChannel(
                originFilePath, originFileInfo.getLocalStorageRoot());
        sortedFileChannel = createSortOutput(originFileInfo, sortedFilePath);
      }
    }

    private void closeFiles() {
      IOUtils.closeQuietly(dfsOriginInput, null);
      IOUtils.closeQuietly(dfsSortedOutput, null);
      IOUtils.closeQuietly(originFileChannel, null);
      IOUtils.closeQuietly(sortedFileChannel, null);
    }

    private void readBufferFully(ByteBuffer buffer) throws IOException {
      if (isDfs) {
        readStreamFully(dfsOriginInput, buffer, originFilePath);
      } else {
        readChannelFully(originFileChannel, buffer, originFilePath);
      }
    }

    private long transferBlock(long offset, long length) throws IOException {
      if (isDfs) {
        return transferStreamFully(dfsOriginInput, dfsSortedOutput, offset, length);
      } else {
        return transferChannelFully(originFileChannel, sortedFileChannel, offset, length);
      }
    }

    public void deleteOriginFiles() throws IOException, InterruptedException {
      boolean deleteSuccess;
      if (isDfs) {
        deleteSuccess = hadoopFs.delete(new Path(originFilePath), false);
      } else if (originFileInfo instanceof LocalFileReservation) {
        ((LocalFileReservation) originFileInfo).deleteSortedSource();
        return;
      } else {
        java.nio.file.Path origin = Paths.get(originFilePath);
        FileChannelUtils.checkShuffleDirectory(originFileInfo.getLocalStorageRoot(), origin);
        deleteSuccess = Files.deleteIfExists(origin);
      }
      if (!deleteSuccess) {
        logger.warn("Clean origin file failed, origin file is : {}", originFilePath);
      }
    }

    protected void readChannelBySize(
        FileChannel channel, ByteBuffer buffer, String path, int toRead) throws IOException {
      int read = 0;
      if (toRead < buffer.capacity()) {
        buffer.limit(toRead);
      }
      while (read != toRead) {
        int tmpRead = channel.read(buffer);
        if (-1 == tmpRead) {
          throw new IOException(
              "Unexpected EOF, file name : "
                  + path
                  + " position :"
                  + channel.position()
                  + " read size :"
                  + read);
        } else {
          read += tmpRead;
          if (!buffer.hasRemaining()) {
            buffer.clear();
            if (toRead - read < buffer.capacity()) {
              buffer.limit(toRead - read);
            }
          }
        }
      }
    }

    private void readBufferBySize(ByteBuffer buffer, int toRead) throws IOException {
      if (isDfs) {
        // DFS does not need to prefetch.
        dfsOriginInput.seek(toRead + dfsOriginInput.getPos());
      } else if (prefetchEnabled) {
        buffer.clear();
        readChannelBySize(originFileChannel, buffer, originFilePath, toRead);
      } else {
        originFileChannel.position(toRead + originFileChannel.position());
      }
    }
  }

  public void cleanupExpiredShuffleKey(Set<String> expiredShuffleKeys) {
    cleaner.cleanupExpiredShuffleKey(expiredShuffleKeys);
  }

  public boolean isShutdown() {
    return shutdown;
  }
}

class PartitionFilesCleaner {
  private static final Logger logger = LoggerFactory.getLogger(PartitionFilesCleaner.class);

  private final Set<PartitionFilesSorter.FileSorter> fileSorters = ConcurrentHashMap.newKeySet();
  private final Lock lock = new ReentrantLock();
  private final Condition notEmpty = lock.newCondition();
  // Guarded by lock. An addition during deletion must wake the next pass too.
  private boolean signalled;
  private final ExecutorService cleaner =
      ThreadUtils.newDaemonSingleThreadExecutor("worker-partition-file-cleaner");

  PartitionFilesCleaner(PartitionFilesSorter partitionFilesSorter) {
    cleaner.submit(
        () -> {
          try {
            while (!partitionFilesSorter.isShutdown()) {
              awaitWork();
              for (PartitionFilesSorter.FileSorter sorter : fileSorters) {
                if (!sorter.getOriginFileInfo().isStreamsEmpty()) {
                  continue;
                }
                try {
                  deleteSource(sorter);
                } catch (IOException e) {
                  logger.error("Failed to delete original file for {}", sorter.getShuffleKey(), e);
                }
              }
            }
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            logger.debug("Partition file cleaner interrupted during shutdown.");
          }
        });
  }

  private void awaitWork() throws InterruptedException {
    lock.lockInterruptibly();
    try {
      // Closing a stream does not signal the cleaner. Recheck pending files
      // without spinning, and wake up sooner if another file arrives.
      if (!signalled && !fileSorters.isEmpty()) {
        notEmpty.await(50, TimeUnit.MILLISECONDS);
      }
      while (fileSorters.isEmpty()) {
        notEmpty.await();
      }
      signalled = false;
    } finally {
      lock.unlock();
    }
  }

  public void add(PartitionFilesSorter.FileSorter fileSorter) throws InterruptedException {
    lock.lockInterruptibly();
    try {
      fileSorters.add(fileSorter);
      signalled = true;
      notEmpty.signal();
    } finally {
      lock.unlock();
    }
  }

  private void deleteSource(PartitionFilesSorter.FileSorter sorter)
      throws IOException, InterruptedException {
    if (sorter.getOriginFileInfo() instanceof LocalFileReservation) {
      // Claim the task before waiting for the directory. The reservation rechecks
      // ownership under the directory lock even if the shuffle expires meanwhile.
      if (fileSorters.remove(sorter)) {
        sorter.deleteOriginFiles();
      }
    } else {
      // Recovered and remote files can only be deleted by path. Keep the task
      // visible until deletion finishes so expiry can wait for this file alone.
      synchronized (sorter) {
        if (fileSorters.contains(sorter)) {
          sorter.deleteOriginFiles();
          fileSorters.remove(sorter);
        }
      }
    }
  }

  public void cleanupExpiredShuffleKey(Set<String> expiredShuffleKeys) {
    for (PartitionFilesSorter.FileSorter sorter : fileSorters) {
      if (expiredShuffleKeys.contains(sorter.getShuffleKey())) {
        synchronized (sorter) {
          fileSorters.remove(sorter);
        }
      }
    }
  }

  public void close() {
    fileSorters.clear();
    cleaner.shutdownNow();
  }
}

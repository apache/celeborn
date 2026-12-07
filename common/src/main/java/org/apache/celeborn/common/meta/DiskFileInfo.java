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

package org.apache.celeborn.common.meta;

import java.io.File;
import java.io.IOException;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;

import com.google.common.annotations.VisibleForTesting;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.celeborn.common.CelebornConf;
import org.apache.celeborn.common.identity.UserIdentifier;
import org.apache.celeborn.common.protocol.StorageInfo;
import org.apache.celeborn.common.util.SecureLocalFileOperations;
import org.apache.celeborn.common.util.Utils;

/*
 * This class will describe shuffle files located on local disks, HDFS and other remote storage.
 * */
public class DiskFileInfo extends FileInfo {
  private static final Logger logger = LoggerFactory.getLogger(DiskFileInfo.class);
  private final String filePath;
  private final StorageInfo.Type storageType;
  // Assigned from the worker configuration on creation or after validating a recovered entry.
  private java.nio.file.Path localStorageRoot;
  private String localStorageRootKey = "";

  public java.nio.file.Path getLocalStorageRoot() {
    return localStorageRoot;
  }

  public void setLocalStorageRoot(java.nio.file.Path root) {
    this.localStorageRoot = root;
  }

  public String getLocalStorageRootKey() {
    return localStorageRootKey;
  }

  public void setLocalStorageRootKey(String rootKey) {
    this.localStorageRootKey = rootKey;
  }

  public DiskFileInfo(
      UserIdentifier userIdentifier,
      boolean partitionSplitEnabled,
      FileMeta fileMeta,
      String filePath,
      StorageInfo.Type storageType) {
    super(userIdentifier, partitionSplitEnabled, fileMeta);
    this.filePath = filePath;
    this.storageType = storageType;
  }

  // only called when restore from pb or in UT
  public DiskFileInfo(
      UserIdentifier userIdentifier,
      boolean partitionSplitEnabled,
      FileMeta fileMeta,
      String filePath,
      StorageInfo.Type storageType,
      long bytesFlushed) {
    super(userIdentifier, partitionSplitEnabled, fileMeta);
    this.filePath = filePath;
    if (storageType != null) {
      this.storageType = storageType;
    } else {
      this.storageType = StorageInfo.Type.HDD;
    }
    this.bytesFlushed = bytesFlushed;
  }

  @VisibleForTesting
  public DiskFileInfo(File file, UserIdentifier userIdentifier, CelebornConf conf) {
    this(
        userIdentifier,
        true,
        new ReduceFileMeta(new ArrayList<>(Arrays.asList(0L)), conf.shuffleChunkSize()),
        file.getAbsolutePath(),
        StorageInfo.Type.HDD);
  }

  public DiskFileInfo(UserIdentifier userIdentifier, FileMeta fileMeta, String filePath) {
    super(userIdentifier, true, fileMeta);
    this.filePath = filePath;
    this.storageType = StorageInfo.Type.HDD;
  }

  public File getFile() {
    return new File(filePath);
  }

  @Override
  public String getFilePath() {
    return filePath;
  }

  public String getSortedPath() {
    return Utils.getSortedFilePath(filePath);
  }

  public String getIndexPath() {
    return Utils.getIndexFilePath(filePath);
  }

  public Path getDfsPath() {
    return new Path(filePath);
  }

  public Path getDfsIndexPath() {
    return new Path(Utils.getIndexFilePath(filePath));
  }

  public Path getDfsSortedPath() {
    return new Path(Utils.getSortedFilePath(filePath));
  }

  public Path getDfsWriterSuccessPath() {
    return new Path(Utils.getWriteSuccessFilePath(filePath));
  }

  public void deleteAllFiles(FileSystem dfsFs) {
    if (isDFS()) {
      try {
        dfsFs.delete(getDfsPath(), false);
        dfsFs.delete(getDfsWriterSuccessPath(), false);
        dfsFs.delete(getDfsIndexPath(), false);
        dfsFs.delete(getDfsSortedPath(), false);
      } catch (Exception e) {
        // ignore delete exceptions because some other workers might be deleting the directory
        logger.debug(
            "delete DFS file {},{},{},{} failed {}",
            getDfsPath(),
            getDfsWriterSuccessPath(),
            getDfsIndexPath(),
            getDfsSortedPath(),
            e);
      }
    } else {
      try {
        deleteLocalFiles();
      } catch (IOException e) {
        logger.warn("Unable to safely delete local shuffle files", e);
      }
    }
  }

  public void deleteLocalFiles() throws IOException {
    SecureLocalFileOperations.deleteFile(localStorageRoot, Paths.get(filePath));
    SecureLocalFileOperations.deleteFile(localStorageRoot, Paths.get(getIndexPath()));
    SecureLocalFileOperations.deleteFile(localStorageRoot, Paths.get(getSortedPath()));
  }

  public String getMountPoint() {
    return ((MapFileMeta) fileMeta).getMountPoint();
  }

  public void setMountPoint(String mountPoint) {
    ((MapFileMeta) fileMeta).setMountPoint(mountPoint);
  }

  public boolean isHdfs() {
    return storageType == StorageInfo.Type.HDFS;
  }

  public boolean isS3() {
    return storageType == StorageInfo.Type.S3;
  }

  public boolean isOSS() {
    return storageType == StorageInfo.Type.OSS;
  }

  public boolean isDFS() {
    return storageType == StorageInfo.Type.HDFS
        || storageType == StorageInfo.Type.S3
        || storageType == StorageInfo.Type.OSS;
  }

  public StorageInfo.Type getStorageType() {
    return storageType;
  }
}

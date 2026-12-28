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

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import org.apache.celeborn.common.meta.DiskFileInfo;

/**
 * Local shuffle files use a configured root, which may be a symbolic link. Only the Worker and
 * trusted administrators may modify the directory tree during these path-based operations.
 */
public final class LocalShuffleFileOperations {
  private LocalShuffleFileOperations() {}

  public static final class InvalidStoragePathException extends IOException {
    InvalidStoragePathException(String message) {
      super(message);
    }
  }

  private static BasicFileAttributes attributes(Path path) throws IOException {
    return Files.readAttributes(path, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
  }

  private static void checkDirectory(Path directory, boolean create) throws IOException {
    BasicFileAttributes attrs;
    try {
      attrs = attributes(directory);
    } catch (NoSuchFileException missing) {
      if (!create) throw missing;
      try {
        // Create in place so the directory inherits its parent's group and default ACL.
        Files.createDirectory(directory);
        return;
      } catch (FileAlreadyExistsException concurrentCreation) {
        // Another partition may have created this directory. Check its type as usual.
        attrs = attributes(directory);
      }
    }
    if (!attrs.isDirectory()) {
      throw new InvalidStoragePathException("Expected a shuffle directory at " + directory);
    }
  }

  static void ensureWorkingRoot(Path root) throws IOException {
    if (Files.isDirectory(root)) {
      return;
    }
    try {
      Files.createDirectories(root);
    } catch (FileAlreadyExistsException e) {
      // A broken working root is a disk error, not a duplicate partition.
      throw new IOException("Cannot create Worker working directory " + root, e);
    }
  }

  private static Path checkedPath(Path root, Path file, boolean createParents) throws IOException {
    Path base = root.toAbsolutePath();
    Path path = file.toAbsolutePath();
    if (!path.startsWith(base) || path.equals(base)) {
      throw new InvalidStoragePathException("Invalid shuffle file relative to " + root);
    }
    Path child = path.subpath(base.getNameCount(), path.getNameCount());
    if (!child.equals(child.normalize()) || child.startsWith("..")) {
      throw new InvalidStoragePathException("Invalid shuffle file relative to " + root);
    }

    if (createParents) {
      ensureWorkingRoot(base);
    }
    Path directory = base;
    for (int i = 0; i < child.getNameCount() - 1; i++) {
      directory = directory.resolve(child.getName(i));
      checkDirectory(directory, createParents);
    }
    return path;
  }

  static boolean cleanupDirectoryExists(Path root, Path directory) throws IOException {
    try {
      checkDirectory(checkedPath(root, directory, false), false);
      return true;
    } catch (NoSuchFileException missing) {
      return false;
    }
  }

  private static long regularFileSize(Path file) throws IOException {
    BasicFileAttributes attrs = attributes(file);
    if (!attrs.isRegularFile()) {
      throw new InvalidStoragePathException("Expected a regular shuffle file at " + file);
    }
    return attrs.size();
  }

  private static long requiredIndexSize(DiskFileInfo info) throws IOException {
    try {
      return regularFileSize(Paths.get(info.getIndexPath()));
    } catch (NoSuchFileException missing) {
      // The data file is present, but its required companion is missing.
      throw new InvalidStoragePathException("Missing shuffle index at " + info.getIndexPath());
    }
  }

  static void checkRecoveredFile(Path root, DiskFileInfo info) throws IOException {
    Path file = checkedPath(root, info.getFile().toPath(), false);
    // The index and sorted names only append a suffix to this checked file name.
    try {
      if (regularFileSize(file) != info.getFileLength()) {
        throw new InvalidStoragePathException("Unexpected shuffle file length at " + file);
      }
    } catch (NoSuchFileException missing) {
      if (!info.isReduceFileMeta()) throw missing;
      // The sorter reorders the blocks without changing their total size, then
      // removes the original once all its readers have finished.
      long size = regularFileSize(Paths.get(info.getSortedPath()));
      long indexSize = requiredIndexSize(info);
      if (size != info.getFileLength() || (size > 0 && indexSize == 0)) {
        throw new InvalidStoragePathException("Incomplete sorted shuffle file at " + file);
      }
      info.getReduceFileMeta().setSorted();
      return;
    }
    if (!info.isReduceFileMeta()) {
      requiredIndexSize(info);
    }
  }

  /** Identity saved at exclusive creation and refreshed only while the writer holds the file. */
  static final class FileIdentity {
    private BasicFileAttributes snapshot;
    private long sizeOnLookupFailure;
    private long lookupFailureMillis;

    private FileIdentity(BasicFileAttributes attrs) {
      snapshot = attrs;
    }

    synchronized void release() {
      snapshot = null;
    }

    private boolean sameFile(BasicFileAttributes attrs) {
      return snapshot != null
          && attrs.isRegularFile()
          && Objects.equals(snapshot.fileKey(), attrs.fileKey());
    }

    private synchronized boolean matches(BasicFileAttributes attrs) {
      return sameFile(attrs)
          && snapshot.size() == attrs.size()
          && snapshot.lastModifiedTime().equals(attrs.lastModifiedTime())
          && snapshot.creationTime().equals(attrs.creationTime());
    }

    private synchronized boolean ownsForRollback(BasicFileAttributes attrs) {
      // An unchanged empty reservation needs no timestamp inference after a failed lookup.
      if (lookupFailureMillis == 0 || sizeOnLookupFailure == 0) return matches(attrs);
      // A recycled file key can also have the same creation time within a filesystem
      // clock tick. Leave recent files and files without a distinct birth time for expiry.
      long created = attrs.creationTime().toMillis();
      return attrs.fileKey() != null
          && sameFile(attrs)
          && attrs.size() == sizeOnLookupFailure
          && snapshot.creationTime().equals(attrs.creationTime())
          && created > 0
          && lookupFailureMillis - created >= TimeUnit.SECONDS.toMillis(1)
          && attrs.creationTime().compareTo(attrs.lastModifiedTime()) < 0
          && attrs.lastModifiedTime().toMillis() <= lookupFailureMillis;
    }
  }

  static FileIdentity createDataFile(Path root, Path file) throws IOException {
    return reserve(checkedPath(root, file, true));
  }

  static FileIdentity createIndexFile(Path root, Path file) throws IOException {
    return reserve(checkedPath(root, file, false));
  }

  private static FileIdentity reserve(Path path) throws IOException {
    Files.createFile(path);
    try {
      return new FileIdentity(attributes(path));
    } catch (IOException failure) {
      try {
        Files.deleteIfExists(path);
      } catch (IOException cleanup) {
        failure.addSuppressed(cleanup);
      }
      throw failure;
    }
  }

  static FileChannel openFile(Path root, Path file, FileIdentity owner) throws IOException {
    Path path = checkedPath(root, file, false);
    BasicFileAttributes attrs = attributes(path);
    if (!owner.matches(attrs) || attrs.size() != 0) {
      throw new InvalidStoragePathException("Shuffle file reservation changed at " + path);
    }
    return FileChannel.open(path, StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS);
  }

  static void recordInterruptedWrite(
      Path root, Path file, FileIdentity owner, BooleanSupplier noCleanupDuringWrite)
      throws IOException {
    BasicFileAttributes attrs = attributes(checkedPath(root, file, false));
    // Older providers can report mtime as creation time. Only the interrupted write may
    // refresh such a snapshot, and only if neither directory was cleaned in the meantime.
    synchronized (owner) {
      if (attrs.fileKey() != null
          && owner.sameFile(attrs)
          && (owner.snapshot.creationTime().equals(attrs.creationTime())
              || (attrs.creationTime().equals(attrs.lastModifiedTime())
                  && noCleanupDuringWrite.getAsBoolean()))) {
        owner.snapshot = attrs;
      }
    }
  }

  static void closeFile(Path root, Path file, FileIdentity owner, FileChannel channel)
      throws IOException {
    if (!channel.isOpen()) return;
    try (FileChannel open = channel) {
      long size = open.size();
      BasicFileAttributes attrs;
      try {
        attrs = attributes(checkedPath(root, file, false));
      } catch (InvalidStoragePathException invalid) {
        throw invalid;
      } catch (IOException lookupFailure) {
        // Retry the entire lookup once while the channel still pins the file key.
        try {
          attrs = attributes(checkedPath(root, file, false));
        } catch (InvalidStoragePathException invalid) {
          throw invalid;
        } catch (IOException retryFailure) {
          synchronized (owner) {
            owner.sizeOnLookupFailure = size;
            owner.lookupFailureMillis = System.currentTimeMillis();
          }
          lookupFailure.addSuppressed(retryFailure);
          throw lookupFailure;
        }
      }
      // An open handle pins the file key through the last write. A successful snapshot
      // requires an exact match on both commit and rollback.
      synchronized (owner) {
        if (!owner.sameFile(attrs)
            || (attrs.fileKey() == null
                && !owner.snapshot.creationTime().equals(attrs.creationTime()))
            || attrs.size() != size) {
          throw new InvalidStoragePathException("Shuffle file reservation changed at " + file);
        }
        owner.snapshot = attrs;
      }
    }
  }

  static long verifyFile(Path root, Path file, FileIdentity owner) throws IOException {
    BasicFileAttributes attrs = attributes(checkedPath(root, file, false));
    if (!owner.matches(attrs)) {
      throw new InvalidStoragePathException("Shuffle file reservation changed at " + file);
    }
    return attrs.size();
  }

  static void deleteFile(Path root, Path file, FileIdentity owner) throws IOException {
    try {
      Path path = checkedPath(root, file, false);
      BasicFileAttributes attrs = attributes(path);
      if (owner.ownsForRollback(attrs)) {
        Files.delete(path);
      }
    } catch (NoSuchFileException missing) {
      // A previous rollback or shuffle cleanup already removed it.
    }
    owner.release();
  }
}

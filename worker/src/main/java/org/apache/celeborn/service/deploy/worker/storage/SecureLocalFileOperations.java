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
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileTime;
import java.util.Objects;

/**
 * Local shuffle writers use a configured root, which may be a symbolic link. Only the Worker and
 * trusted administrators may modify the directory tree during these path-based operations.
 */
public final class SecureLocalFileOperations {
  private SecureLocalFileOperations() {}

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

    if (createParents && !Files.isDirectory(base)) {
      Files.createDirectories(base);
    }
    Path directory = base;
    for (int i = 0; i < child.getNameCount() - 1; i++) {
      directory = directory.resolve(child.getName(i));
      checkDirectory(directory, createParents);
    }
    return path;
  }

  /** Identity saved at exclusive creation, before the path is exposed to a writer. */
  static final class FileIdentity {
    private final Object key;
    private final FileTime created;
    private FileTime modified;

    private FileIdentity(BasicFileAttributes attrs) {
      key = attrs.fileKey();
      created = attrs.creationTime();
      modified = attrs.lastModifiedTime();
    }

    private boolean matches(BasicFileAttributes attrs) {
      if (!attrs.isRegularFile() || !Objects.equals(key, attrs.fileKey())) {
        return false;
      }
      // Some JDKs report mtime as creationTime. After opening, allow writes to the same file
      // key, but require an unchanged mtime before first open and between deletion retries.
      if (modified != null && !modified.equals(attrs.lastModifiedTime())) {
        return false;
      }
      return created.equals(attrs.creationTime())
          || (key != null && attrs.creationTime().equals(attrs.lastModifiedTime()));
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
    FileChannel channel =
        FileChannel.open(path, StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS);
    owner.modified = null;
    return channel;
  }

  static void deleteFile(Path root, Path file, FileIdentity owner) throws IOException {
    try {
      Path path = checkedPath(root, file, false);
      BasicFileAttributes attrs = attributes(path);
      if (owner.matches(attrs)) {
        owner.modified = attrs.lastModifiedTime();
        Files.delete(path);
      }
    } catch (NoSuchFileException missing) {
      // A previous rollback or shuffle cleanup already removed it.
    }
  }
}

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

  private static Path existingRegularFile(Path root, Path file) throws IOException {
    Path path = checkedPath(root, file, false);
    if (!attributes(path).isRegularFile()) {
      throw new InvalidStoragePathException("Expected a regular shuffle file at " + path);
    }
    return path;
  }

  public static void createDataFile(Path root, Path file) throws IOException {
    Files.createFile(checkedPath(root, file, true));
  }

  public static FileChannel openDataFile(Path root, Path file) throws IOException {
    return FileChannel.open(
        existingRegularFile(root, file), StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS);
  }

  public static FileChannel createIndexFile(Path root, Path file) throws IOException {
    return FileChannel.open(
        checkedPath(root, file, false),
        StandardOpenOption.CREATE_NEW,
        StandardOpenOption.WRITE,
        LinkOption.NOFOLLOW_LINKS);
  }

  public static void deleteFile(Path root, Path file) throws IOException {
    try {
      Files.delete(existingRegularFile(root, file));
    } catch (NoSuchFileException missing) {
      // A previous rollback or shuffle cleanup already removed it.
    }
  }
}

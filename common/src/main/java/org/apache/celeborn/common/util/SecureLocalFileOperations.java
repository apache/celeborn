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

package org.apache.celeborn.common.util;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.SeekableByteChannel;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.DirectoryStream;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.nio.file.SecureDirectoryStream;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributeView;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/** File operations relative to a configured local shuffle directory. */
public final class SecureLocalFileOperations {
  private static final ConcurrentHashMap<Path, Object> CREATION_LOCKS = new ConcurrentHashMap<>();

  private SecureLocalFileOperations() {}

  public static final class InvalidStoragePathException extends IOException {
    private InvalidStoragePathException(String message) {
      super(message);
    }
  }

  private static SecureDirectoryStream<Path> openRoot(Path root) throws IOException {
    DirectoryStream<Path> stream = Files.newDirectoryStream(root);
    if (stream instanceof SecureDirectoryStream) return (SecureDirectoryStream<Path>) stream;
    stream.close();
    throw new IOException(
        "Local shuffle storage requires SecureDirectoryStream support at " + root);
  }

  private static Path relative(Path root, Path file) throws IOException {
    Path base = root.toAbsolutePath();
    Path path = file.toAbsolutePath();
    if (!path.startsWith(base) || path.equals(base)) {
      throw new InvalidStoragePathException("Invalid shuffle file relative to " + root);
    }
    Path child = path.subpath(base.getNameCount(), path.getNameCount());
    if (!child.equals(child.normalize()) || child.startsWith("..")) {
      throw new InvalidStoragePathException("Invalid shuffle file relative to " + root);
    }
    return child;
  }

  private static SecureDirectoryStream<Path> openChild(
      SecureDirectoryStream<Path> parent, Path name) throws IOException {
    try {
      return parent.newDirectoryStream(name, LinkOption.NOFOLLOW_LINKS);
    } catch (NoSuchFileException missing) {
      throw missing;
    } catch (IOException error) {
      if (!parent
          .getFileAttributeView(name, BasicFileAttributeView.class, LinkOption.NOFOLLOW_LINKS)
          .readAttributes()
          .isDirectory()) {
        throw new InvalidStoragePathException("Expected a shuffle directory at " + name);
      }
      throw error;
    }
  }

  private static SecureDirectoryStream<Path> openOrCreateChild(
      Path rootPath,
      SecureDirectoryStream<Path> root,
      SecureDirectoryStream<Path> parent,
      Path name)
      throws IOException {
    try {
      return openChild(parent, name);
    } catch (NoSuchFileException missing) {
      // Only missing directories contend for this root. Recheck before publishing an empty
      // directory, since a rename can replace another writer's empty directory.
      synchronized (CREATION_LOCKS.computeIfAbsent(rootPath, ignored -> new Object())) {
        try {
          return openChild(parent, name);
        } catch (NoSuchFileException stillMissing) {
          // SecureDirectoryStream has no mkdirat. Stage directly under the trusted root with
          // normal mkdir permissions, then move into the already opened parent.
          Path staged =
              Files.createDirectory(rootPath.resolve(".celeborn-directory-" + UUID.randomUUID()))
                  .getFileName();
          try {
            root.move(staged, parent, name);
          } catch (FileAlreadyExistsException | DirectoryNotEmptyException exists) {
            // The directory was created concurrently.
          } finally {
            try {
              root.deleteDirectory(staged);
            } catch (NoSuchFileException moved) {
              // A successful move consumed the staging name.
            }
          }
          return openChild(parent, name);
        }
      }
    }
  }

  private interface Operation<T> {
    T apply(SecureDirectoryStream<Path> parent, Path name) throws IOException;
  }

  private static <T> T withParent(
      Path rootPath,
      SecureDirectoryStream<Path> root,
      SecureDirectoryStream<Path> parent,
      Path path,
      int index,
      boolean createParents,
      Operation<T> operation)
      throws IOException {
    Path name = path.getName(index);
    if (index == path.getNameCount() - 1) return operation.apply(parent, name);
    try (SecureDirectoryStream<Path> child =
        createParents ? openOrCreateChild(rootPath, root, parent, name) : openChild(parent, name)) {
      return withParent(rootPath, root, child, path, index + 1, createParents, operation);
    }
  }

  private static <T> T withParent(
      Path workingDir, Path file, boolean createParents, Operation<T> operation)
      throws IOException {
    Path path = relative(workingDir, file);
    // Only the configured working directory may be an alias.
    Path rootPath;
    try {
      rootPath = workingDir.toRealPath();
    } catch (NoSuchFileException missing) {
      if (!createParents) throw missing;
      rootPath = Files.createDirectories(workingDir).toRealPath();
    }
    try (SecureDirectoryStream<Path> root = openRoot(rootPath)) {
      return withParent(rootPath, root, root, path, 0, createParents, operation);
    }
  }

  private static FileChannel channel(SecureDirectoryStream<Path> parent, Path name, boolean create)
      throws IOException {
    Set<OpenOption> options =
        new HashSet<>(Arrays.asList(StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS));
    if (create) {
      options.add(StandardOpenOption.CREATE_NEW);
    } else if (!parent
        .getFileAttributeView(name, BasicFileAttributeView.class, LinkOption.NOFOLLOW_LINKS)
        .readAttributes()
        .isRegularFile()) {
      throw new InvalidStoragePathException("Expected a regular shuffle file at " + name);
    }
    SeekableByteChannel channel = parent.newByteChannel(name, options);
    if (channel instanceof FileChannel) return (FileChannel) channel;
    channel.close();
    throw new IOException("Local shuffle storage requires file channel support");
  }

  public static void createDataFile(Path root, Path file) throws IOException {
    withParent(
        root,
        file,
        true,
        (parent, name) -> {
          try (FileChannel ignored = channel(parent, name, true)) {
            return null;
          }
        });
  }

  public static FileChannel openDataFile(Path root, Path file) throws IOException {
    return withParent(root, file, false, (parent, name) -> channel(parent, name, false));
  }

  public static FileChannel createIndexFile(Path root, Path file) throws IOException {
    return withParent(root, file, false, (parent, name) -> channel(parent, name, true));
  }

  public static void deleteFile(Path root, Path file) throws IOException {
    try {
      withParent(
          root,
          file,
          false,
          (parent, name) -> {
            parent.deleteFile(name);
            return null;
          });
    } catch (NoSuchFileException missing) {
      // A previous rollback or shuffle cleanup already removed it.
    }
  }
}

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

import java.io.Closeable;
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
import java.nio.file.attribute.BasicFileAttributes;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/** File operations relative to a configured local shuffle directory. */
public final class SecureLocalFileOperations {
  private SecureLocalFileOperations() {}

  public static final class InvalidStoragePathException extends IOException {
    InvalidStoragePathException(String message) {
      super(message);
    }
  }

  interface Directory extends Closeable {
    Directory openChild(Path name, boolean create) throws IOException;

    BasicFileAttributes readAttributes(Path name) throws IOException;

    FileChannel openFile(Path name, Set<OpenOption> options) throws IOException;

    void deleteFile(Path name) throws IOException;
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

  private interface Operation<T> {
    T apply(Directory parent, Path name) throws IOException;
  }

  private static <T> T withParent(
      Directory parent, Path path, int index, boolean createParents, Operation<T> operation)
      throws IOException {
    Path name = path.getName(index);
    if (index == path.getNameCount() - 1) return operation.apply(parent, name);
    try (Directory child = parent.openChild(name, createParents)) {
      return withParent(child, path, index + 1, createParents, operation);
    }
  }

  private static <T> T withParent(
      Path workingDir, Path file, boolean createParents, Operation<T> operation)
      throws IOException {
    Path rootPath = workingDir.toAbsolutePath();
    Path path = relative(rootPath, file);
    Directory directory;
    try {
      directory = openRoot(rootPath);
    } catch (NoSuchFileException missing) {
      if (!createParents) throw missing;
      Files.createDirectories(rootPath);
      directory = openRoot(rootPath);
    }
    try (Directory root = directory) {
      return withParent(root, path, 0, createParents, operation);
    }
  }

  private static Directory openRoot(Path root) throws IOException {
    // Only the configured working directory may be an alias.
    return LinuxLocalDirectory.isSupported(root)
        ? LinuxLocalDirectory.openRoot(root)
        : JavaDirectory.openRoot(root.toRealPath());
  }

  private static FileChannel channel(Directory parent, Path name, boolean create)
      throws IOException {
    Set<OpenOption> options =
        new HashSet<>(Arrays.asList(StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS));
    if (create) {
      options.add(StandardOpenOption.CREATE_NEW);
    } else if (!parent.readAttributes(name).isRegularFile()) {
      throw new InvalidStoragePathException("Expected a regular shuffle file at " + name);
    }
    return parent.openFile(name, options);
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

  private static final class JavaDirectory implements Directory {
    private static final ConcurrentHashMap<Path, Object> CREATION_LOCKS = new ConcurrentHashMap<>();

    private final Path rootPath;
    private final SecureDirectoryStream<Path> root;
    private final SecureDirectoryStream<Path> directory;

    private JavaDirectory(
        Path rootPath, SecureDirectoryStream<Path> root, SecureDirectoryStream<Path> directory) {
      this.rootPath = rootPath;
      this.root = root;
      this.directory = directory;
    }

    static Directory openRoot(Path rootPath) throws IOException {
      DirectoryStream<Path> stream = Files.newDirectoryStream(rootPath);
      if (stream instanceof SecureDirectoryStream) {
        SecureDirectoryStream<Path> root = (SecureDirectoryStream<Path>) stream;
        return new JavaDirectory(rootPath, root, root);
      }
      stream.close();
      throw new IOException(
          "Local shuffle storage requires SecureDirectoryStream support at " + rootPath);
    }

    private Directory openChild(Path name) throws IOException {
      try {
        return new JavaDirectory(
            rootPath, root, directory.newDirectoryStream(name, LinkOption.NOFOLLOW_LINKS));
      } catch (NoSuchFileException missing) {
        throw missing;
      } catch (IOException error) {
        if (!readAttributes(name).isDirectory()) {
          throw new InvalidStoragePathException("Expected a shuffle directory at " + name);
        }
        throw error;
      }
    }

    @Override
    public Directory openChild(Path name, boolean create) throws IOException {
      try {
        return openChild(name);
      } catch (NoSuchFileException missing) {
        if (!create) throw missing;
      }
      // SecureDirectoryStream has no mkdirat. Serialize the recheck and move so competing
      // writers cannot replace each other's empty directories.
      synchronized (CREATION_LOCKS.computeIfAbsent(rootPath, ignored -> new Object())) {
        try {
          return openChild(name);
        } catch (NoSuchFileException missing) {
          Path staged =
              Files.createDirectory(rootPath.resolve(".celeborn-directory-" + UUID.randomUUID()))
                  .getFileName();
          try {
            root.move(staged, directory, name);
          } catch (FileAlreadyExistsException | DirectoryNotEmptyException exists) {
            // The directory was created concurrently.
          } finally {
            try {
              root.deleteDirectory(staged);
            } catch (NoSuchFileException moved) {
              // A successful move consumed the staging name.
            }
          }
          return openChild(name);
        }
      }
    }

    @Override
    public BasicFileAttributes readAttributes(Path name) throws IOException {
      return directory
          .getFileAttributeView(name, BasicFileAttributeView.class, LinkOption.NOFOLLOW_LINKS)
          .readAttributes();
    }

    @Override
    public FileChannel openFile(Path name, Set<OpenOption> options) throws IOException {
      SeekableByteChannel channel = directory.newByteChannel(name, options);
      if (channel instanceof FileChannel) return (FileChannel) channel;
      channel.close();
      throw new IOException("Local shuffle storage requires file channel support");
    }

    @Override
    public void deleteFile(Path name) throws IOException {
      directory.deleteFile(name);
    }

    @Override
    public void close() throws IOException {
      directory.close();
    }
  }
}

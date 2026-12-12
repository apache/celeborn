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
import java.nio.charset.Charset;
import java.nio.file.AccessDeniedException;
import java.nio.file.FileSystemException;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.Set;

import com.sun.jna.Library;
import com.sun.jna.Native;
import com.sun.jna.Platform;
import org.slf4j.LoggerFactory;

import org.apache.celeborn.service.deploy.worker.storage.SecureLocalFileOperations.Directory;
import org.apache.celeborn.service.deploy.worker.storage.SecureLocalFileOperations.InvalidStoragePathException;

/** A directory opened for path resolution without requiring permission to list its entries. */
final class LinuxLocalDirectory implements Directory {
  private static final Path PROCESS_FILE_DESCRIPTORS = Paths.get("/proc/self/fd");
  private static final Charset PATH_ENCODING =
      Charset.forName(System.getProperty("sun.jnu.encoding", Charset.defaultCharset().name()));

  private static final int AT_FDCWD = -100;
  private static final int O_PATH = 010000000;
  private static final int O_CLOEXEC = 02000000;
  // The AArch64 Linux ABI uses different values for O_DIRECTORY and O_NOFOLLOW.
  private static final boolean AARCH64 = "aarch64".equals(Platform.ARCH);
  private static final int O_DIRECTORY = AARCH64 ? 040000 : 0200000;
  private static final int O_NOFOLLOW = AARCH64 ? 0100000 : 0400000;
  private static final int DIRECTORY_FLAGS = O_PATH | O_CLOEXEC | O_DIRECTORY;
  private static final boolean HAS_DIRECTORY_HANDLES =
      Platform.isLinux()
          && (AARCH64 || "x86-64".equals(Platform.ARCH))
          && Files.isDirectory(PROCESS_FILE_DESCRIPTORS);

  private static final int EPERM = 1;
  private static final int ENOENT = 2;
  private static final int EACCES = 13;
  private static final int EEXIST = 17;
  private static final int ENOTDIR = 20;
  private static final int ELOOP = 40;

  interface LibC extends Library {
    int openat(int dirfd, byte[] path, int flags);

    int mkdirat(int dirfd, byte[] path, int mode);

    int unlinkat(int dirfd, byte[] path, int flags);

    int close(int fd);
  }

  private static final class NativeLibrary {
    private static final LibC LIBC = load();

    private static LibC load() {
      try {
        return Native.load(Platform.C_LIBRARY_NAME, LibC.class);
      } catch (LinkageError e) {
        LoggerFactory.getLogger(LinuxLocalDirectory.class)
            .warn(
                "Could not load Linux directory operations. Using Java secure directory streams.",
                e);
        return null;
      }
    }
  }

  private final int fd;
  private final Path logicalPath;
  private final Path openedPath;

  private LinuxLocalDirectory(int fd, Path logicalPath) {
    this.fd = fd;
    this.logicalPath = logicalPath;
    // Use the open descriptor for FileChannel operations while this handle is held. Resolving
    // this path to a filesystem name would discard the binding to the opened directory.
    this.openedPath = PROCESS_FILE_DESCRIPTORS.resolve(Integer.toString(fd));
  }

  static boolean isSupported(Path path) {
    return HAS_DIRECTORY_HANDLES
        && path.getFileSystem() == FileSystems.getDefault()
        && NativeLibrary.LIBC != null;
  }

  static Directory openRoot(Path path) throws IOException {
    // Let the kernel follow a configured alias even when its target has a legacy name.
    return open(AT_FDCWD, path, path, DIRECTORY_FLAGS);
  }

  private static Directory open(int parent, Path name, Path logicalPath, int flags)
      throws IOException {
    int fd = NativeLibrary.LIBC.openat(parent, nativePath(name), flags);
    if (fd < 0) {
      int errno = Native.getLastError();
      if (errno == ENOTDIR || errno == ELOOP) {
        throw new InvalidStoragePathException("Expected a shuffle directory at " + logicalPath);
      }
      throw fileException(errno, logicalPath, "openat");
    }
    return new LinuxLocalDirectory(fd, logicalPath);
  }

  @Override
  public Directory openChild(Path name, boolean create) throws IOException {
    Path childPath = logicalPath.resolve(name);
    try {
      return open(fd, name, childPath, DIRECTORY_FLAGS | O_NOFOLLOW);
    } catch (NoSuchFileException missing) {
      if (!create) throw missing;
    }
    // mkdirat inherits permissions from this directory and never replaces an existing entry.
    if (NativeLibrary.LIBC.mkdirat(fd, nativePath(name), 0777) != 0) {
      int errno = Native.getLastError();
      if (errno != EEXIST) throw fileException(errno, childPath, "mkdirat");
    }
    return open(fd, name, childPath, DIRECTORY_FLAGS | O_NOFOLLOW);
  }

  @Override
  public BasicFileAttributes readAttributes(Path name) throws IOException {
    return Files.readAttributes(
        openedPath.resolve(name), BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
  }

  @Override
  public FileChannel openFile(Path name, Set<OpenOption> options) throws IOException {
    return FileChannel.open(openedPath.resolve(name), options);
  }

  @Override
  public void deleteFile(Path name) throws IOException {
    if (NativeLibrary.LIBC.unlinkat(fd, nativePath(name), 0) != 0) {
      throw fileException(Native.getLastError(), logicalPath.resolve(name), "unlinkat");
    }
  }

  @Override
  public void close() {
    // Linux releases this descriptor even if close is interrupted. Retrying could close a
    // descriptor already reused by another thread.
    NativeLibrary.LIBC.close(fd);
  }

  private static byte[] nativePath(Path path) {
    return Native.toByteArray(path.toString(), PATH_ENCODING);
  }

  private static IOException fileException(int errno, Path path, String operation) {
    String reason = operation + " failed with errno " + errno;
    switch (errno) {
      case ENOENT:
        return new NoSuchFileException(path.toString(), null, reason);
      case EACCES:
      case EPERM:
        return new AccessDeniedException(path.toString(), null, reason);
      default:
        return new FileSystemException(path.toString(), null, reason);
    }
  }
}

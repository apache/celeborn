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

package org.apache.celeborn.service.deploy.worker.storage

import java.io.{File, IOException}
import java.nio.channels.{ClosedByInterruptException, FileChannel}
import java.nio.file.{Files, Path, Paths}
import java.nio.file.attribute.BasicFileAttributes
import java.text.Normalizer
import java.util.Locale
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.locks.{Lock, StampedLock}

import scala.util.control.NonFatal

import com.google.common.collect.MapMaker

import org.apache.celeborn.common.identity.UserIdentifier
import org.apache.celeborn.common.meta.{DiskFileInfo, FileMeta}
import org.apache.celeborn.common.protocol.StorageInfo

/** Only live local writers need file identities. Recovered metadata never authorizes rollback. */
final private[worker] class LocalFileReservation(
    user: UserIdentifier,
    split: Boolean,
    meta: FileMeta,
    path: String,
    storage: StorageInfo.Type,
    workingDir: File,
    directory: LocalFileReservation.Shuffle)
  extends DiskFileInfo(user, split, meta, path, storage) {

  private val data = directory.withFiles {
    LocalShuffleFileOperations.createDataFile(workingDir.toPath, getFile.toPath)
  }
  private var index: LocalShuffleFileOperations.FileIdentity = _

  def openDataFile(): FileChannel = directory.withFiles {
    LocalShuffleFileOperations.openFile(workingDir.toPath, getFile.toPath, data)
  }

  def createIndexFile(): FileChannel = directory.withFiles {
    val file = Paths.get(getIndexPath)
    index = LocalShuffleFileOperations.createIndexFile(workingDir.toPath, file)
    LocalShuffleFileOperations.openFile(workingDir.toPath, file, index)
  }

  def writeData(write: => Unit): Unit = writeFile(getFile.toPath, data)(write)

  def writeIndex(write: => Unit): Unit = writeFile(Paths.get(getIndexPath), index)(write)

  private def writeFile(
      path: => Path,
      owner: LocalShuffleFileOperations.FileIdentity)(write: => Unit): Unit = {
    // An interrupt closes the channel before we can take the usual snapshot. An optimistic
    // stamp detects cleanup during the write without blocking it on disk I/O.
    val appStamp = directory.application.tryOptimisticRead()
    val shuffleStamp = directory.tryOptimisticRead()
    try write
    catch {
      case e: ClosedByInterruptException =>
        try {
          LocalShuffleFileOperations.recordInterruptedWrite(
            workingDir.toPath,
            path,
            owner,
            () => directory.validate(shuffleStamp) && directory.application.validate(appStamp))
        } catch {
          case NonFatal(error) => e.addSuppressed(error)
        }
        throw e
    }
  }

  def closeDataFile(channel: FileChannel): Unit =
    LocalShuffleFileOperations.closeFile(workingDir.toPath, getFile.toPath, data, channel)

  def closeIndexFile(channel: FileChannel): Unit =
    LocalShuffleFileOperations.closeFile(workingDir.toPath, Paths.get(getIndexPath), index, channel)

  def withCleanup[T](f: => T): T = directory.withCleanup(f)

  def commit(publish: => Unit): Unit = directory.withFiles {
    // Earlier flushes may have used open handles whose paths have since disappeared or changed.
    val size = LocalShuffleFileOperations.verifyFile(workingDir.toPath, getFile.toPath, data)
    if (size != getFileLength) {
      throw new IOException(s"Expected $getFileLength bytes at $getFile but found $size")
    }
    if (index != null) {
      LocalShuffleFileOperations.verifyFile(workingDir.toPath, Paths.get(getIndexPath), index)
    }
    publish
    // Committed files no longer need rollback snapshots.
    data.release()
    index = null
  }

  // Keep the data name reserved until the index acquired by this writer is gone.
  def deleteOwnedFiles(): Unit = {
    if (index != null) {
      LocalShuffleFileOperations.deleteFile(workingDir.toPath, Paths.get(getIndexPath), index)
      index = null
    }
    LocalShuffleFileOperations.deleteFile(workingDir.toPath, getFile.toPath, data)
  }
}

private[worker] object LocalFileReservation {
  // Whole-application cleanup takes the parent write lock. Deleting one shuffle only needs
  // exclusive access to that shuffle, so other shuffles can still create and commit files.
  // Cache the lock itself. The read/write views must retain the weakly cached value
  // through unlock, even when a cleanup task has no live reservation.
  final class Shuffle(val application: StampedLock) extends StampedLock {
    def withFiles[T](f: => T): T =
      withLock(application.asReadLock())(withLock(asReadLock())(f))

    def withCleanup[T](f: => T): T =
      withLock(application.asReadLock())(withLock(asWriteLock())(f))
  }

  // Cache the physical roots for this Worker. Only aliases of the same application directory
  // should share a lock, even when a recursive delete is slow.
  final class Locks {
    private val roots = new ConcurrentHashMap[File, AnyRef]()
    private val applications =
      new MapMaker().weakValues().makeMap[(AnyRef, String), StampedLock]()
    private val shuffles = new MapMaker().weakValues().makeMap[(StampedLock, Int), Shuffle]()

    def shuffle(root: File, appId: String, shuffleId: Int): Shuffle = {
      val application = lockFor(root, appId)
      shuffles.computeIfAbsent((application, shuffleId), _ => new Shuffle(application))
    }

    def withApplicationCleanup[T](root: File, appId: String)(f: => T): T =
      withLock(lockFor(root, appId).asWriteLock())(f)

    private def lockFor(root: File, appId: String): StampedLock = {
      var identity = roots.get(root)
      if (identity == null) {
        // Resolve the root outside map callbacks so a slow disk cannot block other roots.
        val path = root.toPath
        LocalShuffleFileOperations.ensureWorkingRoot(path)
        val key = Files.readAttributes(path, classOf[BasicFileAttributes]).fileKey()
        identity = if (key != null) key else path.toRealPath()
        roots.put(root, identity)
      }
      val name = Normalizer.normalize(appId, Normalizer.Form.NFD).toLowerCase(Locale.ROOT)
      applications.computeIfAbsent((identity, name), _ => new StampedLock())
    }
  }

  def requireReservation(info: DiskFileInfo): LocalFileReservation = info match {
    case local: LocalFileReservation => local
    case _ => throw new IOException(s"Missing local reservation for ${info.getFilePath}")
  }

  private def withLock[T](lock: Lock)(f: => T): T = {
    lock.lock()
    try f
    finally lock.unlock()
  }
}

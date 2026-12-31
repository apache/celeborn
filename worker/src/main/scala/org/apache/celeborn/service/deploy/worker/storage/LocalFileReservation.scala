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
import java.nio.channels.{ClosedByInterruptException, ClosedChannelException, FileChannel}
import java.nio.file.{Files, Path, Paths}
import java.nio.file.attribute.BasicFileAttributes
import java.text.Normalizer
import java.util.Locale
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.locks.{Lock, StampedLock}

import scala.util.control.NonFatal

import com.google.common.collect.MapMaker

import org.apache.celeborn.common.identity.UserIdentifier
import org.apache.celeborn.common.meta.{DiskFileInfo, DiskInfo, DiskStatus, FileMeta}
import org.apache.celeborn.common.util.Utils

/** Only live local writers need file identities. Recovered metadata never authorizes rollback. */
final private[worker] class LocalFileReservation(
    user: UserIdentifier,
    split: Boolean,
    meta: FileMeta,
    path: String,
    val disk: DiskInfo,
    workingDir: File,
    directory: LocalFileReservation.Shuffle)
  extends DiskFileInfo(user, split, meta, path, disk.storageType) {

  setLocalStorageRoot(workingDir.toPath)

  // The caller holds the reservation locks through registration in StorageManager.
  private val data = LocalShuffleFileOperations.createDataFile(workingDir.toPath, getFile.toPath)
  @volatile private var index: LocalShuffleFileOperations.FileIdentity = _
  private var indexClosing = false
  private var indexWrites = 0
  private var indexFailure: Throwable = _
  private var pendingIndexClose: FileChannel = _
  private var pendingRollback: () => Unit = _

  // A notification during construction belongs only to this target, never to its memory source.
  @volatile private var failed = false

  def markDeviceFailed(): Unit = failed = true

  def deviceFailed: Boolean = failed || disk.synchronized(disk.status == DiskStatus.CRITICAL_ERROR)

  def openDataFile(): FileChannel = directory.withFiles {
    LocalShuffleFileOperations.openFile(workingDir.toPath, getFile.toPath, data)
  }

  def createIndexFile(): FileChannel = directory.withReservation {
    // The disk can fail between data file creation and acquiring the index reservation.
    if (!disk.synchronized(disk.isHealthy)) {
      throw new IOException(
        s"Disk ${disk.mountPoint} became unavailable before creating $getIndexPath")
    }
    val file = Paths.get(getIndexPath)
    index = LocalShuffleFileOperations.createIndexFile(workingDir.toPath, file)
    LocalShuffleFileOperations.openFile(workingDir.toPath, file, index)
  }

  def writeData(write: => Unit): Unit = withChannel(getFile.toPath, data)(write)

  def writeIndex(write: => Unit): Unit = {
    val owner = synchronized {
      if (indexClosing || index == null) throw new ClosedChannelException()
      indexWrites += 1
      index
    }
    try withIndexChannel(owner)(write)
    finally {
      val close = synchronized {
        indexWrites -= 1
        if (indexWrites == 0) pendingIndexClose else null
      }
      if (close != null) {
        try Utils.tryLogNonFatalError(finishIndexClose(close, owner))
        finally {
          val retry = synchronized {
            pendingIndexClose = null
            val task = pendingRollback
            pendingRollback = null
            task
          }
          if (retry != null) retry()
        }
      }
    }
  }

  // A deferred close can snapshot a partial index. Keep the first error even after
  // the last writer clears pendingIndexClose and rollback becomes safe.
  private def withIndexChannel(owner: LocalShuffleFileOperations.FileIdentity)(
      operation: => Unit): Unit = {
    try withChannel(Paths.get(getIndexPath), owner)(operation)
    catch {
      case error: Throwable =>
        synchronized {
          if (indexFailure == null) indexFailure = error
        }
        throw error
    }
  }

  private def withChannel(
      path: => Path,
      owner: LocalShuffleFileOperations.FileIdentity)(operation: => Unit): Unit = {
    // An interrupt closes the channel before we can take the usual snapshot. An optimistic
    // stamp detects cleanup during a write, force or size lookup without blocking disk I/O.
    val appStamp = directory.application.tryOptimisticRead()
    val shuffleStamp = directory.tryOptimisticRead()
    try operation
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

  def closeDataFile(channel: FileChannel): Unit = withChannel(getFile.toPath, data) {
    LocalShuffleFileOperations.closeFile(workingDir.toPath, getFile.toPath, data, channel)
  }

  def closeIndexFile(channel: FileChannel): Unit = {
    val owner = synchronized {
      if (indexClosing) return
      indexClosing = true
      // RegionFinish does not take the partition writer lock. The last admitted write
      // must finish before we measure and close the index, even if rollback races it.
      if (indexWrites != 0) {
        pendingIndexClose = channel
        return
      }
      index
    }
    finishIndexClose(channel, owner)
  }

  private def finishIndexClose(
      channel: FileChannel,
      owner: LocalShuffleFileOperations.FileIdentity): Unit = {
    withIndexChannel(owner) {
      LocalShuffleFileOperations.closeFile(
        workingDir.toPath,
        Paths.get(getIndexPath),
        owner,
        channel)
    }
  }

  def withCleanup[T](f: => T): T = directory.withCleanup(f)

  def hasIndex: Boolean = index != null

  private def indexClosePending: Boolean = synchronized { pendingIndexClose != null }

  private def requireIndexClosed(forCommit: Boolean): Unit = synchronized {
    if (pendingIndexClose != null)
      throw new IOException(s"Index close still pending for $getIndexPath")
    if (forCommit && indexFailure != null) {
      throw new IOException(s"Failed to write or close $getIndexPath", indexFailure)
    }
  }

  // Schedule deletion only after the final snapshot. Never wait for an event thread
  // while holding a directory lock or run the disk cleaner on the event thread.
  def afterIndexClose(submit: => Unit): Unit = {
    synchronized {
      if (pendingIndexClose != null) {
        pendingRollback = () => submit
        return
      }
    }
    submit
  }

  def tryRollback(f: => Unit): Boolean = {
    if (indexClosePending) return false
    val app = directory.application.tryReadLock()
    if (app == 0L) return false
    try {
      val shuffle = directory.tryWriteLock()
      if (shuffle == 0L) return false
      try f
      finally directory.unlockWrite(shuffle)
      true
    } finally directory.application.unlockRead(app)
  }

  def withRetryCleanup(f: => Unit): Unit = {
    requireIndexClosed(forCommit = false)
    directory.withReservation(f, exclusive = true)
  }

  def commit(publish: => Unit): Unit = directory.withFiles {
    requireIndexClosed(forCommit = true)
    // Earlier flushes may have used open handles whose paths have since disappeared or changed.
    val size = LocalShuffleFileOperations.verifyFile(workingDir.toPath, getFile.toPath, data)
    if (size != getFileLength) {
      throw new IOException(s"Expected $getFileLength bytes at $getFile but found $size")
    }
    if (index != null) {
      LocalShuffleFileOperations.verifyFile(workingDir.toPath, Paths.get(getIndexPath), index)
    }
    // Keep the verified identities until individual release. A replacement may already
    // occupy the same name by the time the release gets the directory lock.
    publish
  }

  // Check the original reservation under the directory read locks. Shutdown can
  // interrupt the cleaner while it is waiting for an outstanding release.
  @throws[IOException]
  @throws[InterruptedException]
  def deleteSortedSource(): Unit = directory.withReservation {
    LocalShuffleFileOperations.deleteFile(workingDir.toPath, getFile.toPath, data)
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
  // Use the same key for cleanup and locks on case-insensitive and normalizing filesystems.
  def directoryName(appId: String): String =
    Normalizer.normalize(appId, Normalizer.Form.NFD).toLowerCase(Locale.ROOT)

  // Whole-application cleanup takes the parent write lock. Deleting one shuffle only needs
  // exclusive access to that shuffle, so other shuffles can still create and commit files.
  // Cache the lock itself. The read/write views must retain the weakly cached value
  // through unlock, even when a cleanup task has no live reservation.
  final class Shuffle(val application: StampedLock) extends StampedLock {
    // ReserveSlots can cancel a creator waiting to reserve a file or retry its old rollback.
    def withReservation[T](f: => T, exclusive: Boolean = false): T = {
      val lock = if (exclusive) asWriteLock() else asReadLock()
      withLock(application.asReadLock(), interruptible = true)(
        withLock(lock, interruptible = true)(f))
    }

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
      applications.computeIfAbsent((identity, directoryName(appId)), _ => new StampedLock())
    }
  }

  def requireReservation(info: DiskFileInfo): LocalFileReservation = info match {
    case local: LocalFileReservation => local
    case _ => throw new IOException(s"Missing local reservation for ${info.getFilePath}")
  }

  private def withLock[T](lock: Lock, interruptible: Boolean = false)(f: => T): T = {
    if (interruptible) {
      try lock.lockInterruptibly()
      catch {
        case e: InterruptedException =>
          Thread.currentThread().interrupt()
          throw e
      }
    } else lock.lock()
    try f
    finally lock.unlock()
  }
}

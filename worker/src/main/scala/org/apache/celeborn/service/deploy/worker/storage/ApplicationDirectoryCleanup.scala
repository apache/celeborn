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

import java.io.File
import java.util.concurrent.{Executor, RejectedExecutionException, TimeUnit}

import scala.collection.mutable
import scala.util.control.NonFatal

import org.apache.celeborn.common.internal.Logging

/** Coordinates queued local cleanup tasks with file registration under the same lock. */
final private[storage] class ApplicationDirectoryCleanup(lock: AnyRef) extends Logging {
  private val pending = mutable.Map.empty[String, mutable.Map[File, Runnable]]
  // Distinct directories can share a key on a case-sensitive filesystem. Keep the key
  // unavailable to writers until every claimed directory has finished cleanup.
  private val deleting = mutable.Map.empty[File, mutable.Set[File]]

  private def directoryKey(dir: File): File =
    new File(dir.getParentFile, LocalFileReservation.directoryName(dir.getName))

  def cancelPending(appId: String): Unit = lock.synchronized {
    pending.remove(LocalFileReservation.directoryName(appId))
  }

  def isDeleting(dir: File): Boolean = lock.synchronized {
    deleting.nonEmpty && deleting.contains(directoryKey(dir))
  }

  def awaitAvailableDirectory(dirs: => List[File], waitNanos: Long): Option[File] =
    lock.synchronized {
      val deadline = System.nanoTime() + waitNanos
      var candidates = dirs
      var available = candidates.find(dir => !isDeleting(dir))
      var remaining = deadline - System.nanoTime()
      while (candidates.nonEmpty && available.isEmpty && remaining > 0) {
        TimeUnit.NANOSECONDS.timedWait(lock, remaining)
        candidates = dirs
        available = candidates.find(dir => !isDeleting(dir))
        remaining = deadline - System.nanoTime()
      }
      available
    }

  def submit(
      candidates: List[(File, Executor)],
      expireBefore: Long,
      activeApplications: => Set[String],
      canDelete: => Boolean = true)(delete: File => Unit): Unit = {
    if (candidates.isEmpty) return
    val tasks = lock.synchronized {
      val active = activeApplications.map(LocalFileReservation.directoryName)
      candidates.flatMap { case (dir, executor) =>
        val key = directoryKey(dir)
        val appId = key.getName
        if (active.contains(appId) || deleting.get(key).exists(_.contains(dir))) {
          None
        } else {
          val appTasks = pending.getOrElseUpdate(appId, mutable.Map.empty)
          if (appTasks.contains(dir)) {
            None
          } else {
            val task = new Runnable {
              override def run(): Unit = {
                val claimed = lock.synchronized {
                  removePending(dir, this) && canDelete &&
                  deleting.getOrElseUpdate(key, mutable.Set.empty).add(dir)
                }
                if (claimed) {
                  try {
                    if (dir.lastModified() < expireBefore) {
                      logInfo(s"Deleting expired application directory $dir.")
                      delete(dir)
                    }
                  } catch {
                    case NonFatal(e) =>
                      logWarning(s"Failed to clean up application directory $dir.", e)
                  } finally lock.synchronized {
                    val dirs = deleting(key)
                    dirs -= dir
                    if (dirs.isEmpty) {
                      deleting -= key
                      lock.notifyAll()
                    }
                  }
                }
              }
            }
            appTasks.put(dir, task)
            Some((dir, executor, task))
          }
        }
      }
    }

    tasks.foreach { case (dir, executor, task) =>
      try executor.execute(task)
      catch {
        case e: RejectedExecutionException =>
          lock.synchronized { removePending(dir, task) }
          logDebug(s"Disk cleaner stopped before scheduling cleanup for $dir.", e)
      }
    }
  }

  private def removePending(dir: File, task: Runnable): Boolean = {
    val appId = LocalFileReservation.directoryName(dir.getName)
    pending.get(appId).exists { appTasks =>
      if (appTasks.get(dir).contains(task)) {
        appTasks.remove(dir)
        if (appTasks.isEmpty) pending.remove(appId)
        true
      } else {
        false
      }
    }
  }
}

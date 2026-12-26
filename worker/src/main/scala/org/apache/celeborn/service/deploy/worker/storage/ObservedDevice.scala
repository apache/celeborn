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

import java.util
import java.util.{List => JList, Set => JSet}
import java.util.concurrent.{ConcurrentHashMap, CopyOnWriteArrayList}

import scala.collection.JavaConverters._

import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.internal.Logging
import org.apache.celeborn.common.meta.{DeviceInfo, DiskInfo, DiskStatus}
import org.apache.celeborn.common.metrics.source.AbstractSource
// Can Remove this if celeborn don't support scala211 in future
import org.apache.celeborn.common.util.FunctionConverter._
import org.apache.celeborn.common.util.JavaUtils

class ObservedDevice(val deviceInfo: DeviceInfo, conf: CelebornConf, workerSource: AbstractSource)
  extends Logging {

  val diskInfos = JavaUtils.newConcurrentHashMap[String, DiskInfo]()
  deviceInfo.diskInfos.foreach { diskInfo => diskInfos.put(diskInfo.mountPoint, diskInfo) }

  val observers: JSet[DeviceObserver] = ConcurrentHashMap.newKeySet[DeviceObserver]()

  val sysBlockDir: String = conf.workerDiskMonitorSysBlockDir

  val nonCriticalErrors: ConcurrentHashMap[DiskStatus, JList[Long]] =
    JavaUtils.newConcurrentHashMap[DiskStatus, JList[Long]]()
  val notifyErrorThreshold: Int = conf.workerDiskMonitorNotifyErrorThreshold
  val notifyErrorExpireTimeout: Long = conf.workerDiskMonitorNotifyErrorExpireTimeout

  private var previousSample: Option[DeviceInfo.IoCounters] = None

  def addObserver(observer: DeviceObserver): Unit = {
    observers.add(observer)
  }

  def removeObserver(observer: DeviceObserver): Unit = {
    observers.remove(observer)
  }

  def notifyObserversOnError(mountPoints: List[String], diskStatus: DiskStatus): Unit =
    this.synchronized {
      mountPoints.foreach { mountPoint =>
        diskInfos.get(mountPoint).setStatus(diskStatus)
      }
      // observer.notifyDeviceError might remove itself from observers,
      // so we need to use tmpObservers
      val tmpObservers = new util.HashSet[DeviceObserver](observers)
      tmpObservers.forEach { ob: DeviceObserver =>
        mountPoints.foreach { mountPoint =>
          ob.notifyError(mountPoint, diskStatus)
        }
      }
    }

  def notifyObserversOnNonCriticalError(mountPoints: List[String], diskStatus: DiskStatus): Unit =
    this.synchronized {
      nonCriticalErrors.computeIfAbsent(
        diskStatus,
        (_: DiskStatus) => {
          val list = new CopyOnWriteArrayList[Long]()
          // Preserve existing block device series. Synthetic names can contain
          // paths that collide after Prometheus metric name normalization.
          val metric = s"${diskStatus.toMetric}_Count"
          if (deviceInfo.blockDeviceResolved) {
            workerSource.addGauge(s"Device_${deviceInfo.name}_$metric")(() => list.size())
          } else {
            workerSource.addGauge(s"Device_$metric", Map("device" -> deviceInfo.name))(() =>
              list.size())
          }
          list
        }).add(System.currentTimeMillis())
      mountPoints.foreach { mountPoint =>
        diskInfos.get(mountPoint).setStatus(diskStatus)
      }
      val tmpObservers = new util.HashSet[DeviceObserver](observers)
      tmpObservers.forEach { ob: DeviceObserver =>
        mountPoints.foreach { mountPoint =>
          ob.notifyNonCriticalError(mountPoint, diskStatus)
        }
      }
    }

  def notifyObserversOnHealthy(mountPoint: String): Unit = this.synchronized {
    diskInfos.get(mountPoint).setStatus(DiskStatus.HEALTHY)
    val tmpObservers = new util.HashSet[DeviceObserver](observers)
    tmpObservers.forEach { ob: DeviceObserver =>
      ob.notifyHealthy(mountPoint)
    }
  }

  def notifyObserversOnHighDiskUsage(mountPoint: String): Unit = this.synchronized {
    diskInfos.get(mountPoint).setStatus(DiskStatus.HIGH_DISK_USAGE)
    val tmpObservers = new util.HashSet[DeviceObserver](observers)
    tmpObservers.forEach { ob: DeviceObserver =>
      ob.notifyHighDiskUsage(mountPoint)
    }
  }

  /**
   * @return true if device is hang
   */
  def ioHang(): Boolean = {
    val previous = previousSample
    // A failed read breaks the sequence. Recovery must prime a new baseline.
    previousSample = deviceInfo.sampleCounters(sysBlockDir)
    (previous, previousSample) match {
      case (Some(last), Some(now)) =>
        val readHang = last.readComplete == now.readComplete &&
          now.readInflight >= last.readInflight && last.readInflight > 0
        val writeHang = last.writeComplete == now.writeComplete &&
          now.writeInflight >= last.writeInflight && last.writeInflight > 0
        if (readHang || writeHang) {
          logError(s"IO Hang on ${deviceInfo.name}: $last -> $now")
        }
        readHang || writeHang
      case _ => false
    }
  }

  override def toString: String = {
    s"DeviceName: ${deviceInfo.name}\tMount Infos: ${diskInfos.values().asScala.mkString("\n")}"
  }
}

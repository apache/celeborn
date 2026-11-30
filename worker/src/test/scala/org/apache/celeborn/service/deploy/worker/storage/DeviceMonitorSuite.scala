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
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Paths}
import java.util.{ArrayList => jArrayList}
import java.util.concurrent.atomic.AtomicBoolean

import scala.collection.JavaConverters._
import scala.collection.mutable.ListBuffer

import org.junit.Assert.assertEquals
import org.mockito.MockitoSugar._
import org.scalatest.funsuite.AnyFunSuite

import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.CelebornConf.WORKER_DISK_MONITOR_CHECK_INTERVAL
import org.apache.celeborn.common.meta.{DeviceInfo, DiskInfo, DiskStatus}
import org.apache.celeborn.common.protocol.StorageInfo
import org.apache.celeborn.common.util.{JavaUtils, ThreadUtils, Utils}
import org.apache.celeborn.service.deploy.worker.WorkerSource

class DeviceMonitorSuite extends AnyFunSuite {
  val dfCmd = "df -ah"
  val dfOut =
    """
      |Filesystem      Size  Used Avail  Use% Mounted on
      |devtmpfs         32G     0   32G    0% /dev
      |tmpfs            32G  108K   32G    1% /dev/shm
      |tmpfs            32G  672K   32G    1% /run
      |tmpfs            32G     0   32G    0% /sys/fs/cgroup
      |/dev/vda1       118G   43G   71G   38% /
      |tmpfs           6.3G     0  6.3G    0% /run/user/0
      |/dev/vda        1.8T   91G  1.7T    6% /mnt/disk1
      |/dev/vdb        1.8T   91G  1.7T    6% /mnt/disk2
      |tmpfs           6.3G     0  6.3G    0% /run/user/1001
      |""".stripMargin
  val dfOut2 =
    """
      |Filesystem      Size  Used Avail  Use% Mounted on
      |devtmpfs         32G     0   32G    0% /dev
      |tmpfs            32G  108K   32G    1% /dev/shm
      |tmpfs            32G  672K   32G    1% /run
      |tmpfs            32G     0   32G    0% /sys/fs/cgroup
      |/dev/vda1       118G   43G   71G   38% /
      |tmpfs           6.3G     0  6.3G    0% /run/user/0
      |/dev/vda        1.3T   95G  1.2T    7% /mnt/disk1
      |/dev/vdb        1.8T   91G  1.7T    6% /mnt/disk2
      |/dev/vda        1.3T   95G  1.2T    7% /mnt/disk3
      |/dev/vdb        1.8T   91G  1.7T    6% /mnt/disk4
      |/dev/vdb        1.8T   91G  1.7T    6% /mnt/disk5
      |tmpfs           6.3G     0  6.3G    0% /run/user/1001
      |""".stripMargin

  val lsCmd = "ls /sys/block/"
  val lsOut = "loop0  loop1  loop2  loop3  loop4  loop5  loop6  loop7  vda  vdb"

  val dfBCmd1 = "df -B1 /mnt/disk1"
  val dfBCmd2 = "df -B1 /mnt/disk2"
  val dfBCmd3 = "df -B1 /mnt/disk3"
  val dfBCmd4 = "df -B1 /mnt/disk4"
  val dfBCmd5 = "df -B1 /mnt/disk5"

  val dfBOut1 =
    """
      |Filesystem     1B-blocks            Used          Available Use% Mounted on
      |/dev/vda   1395864371200    102005473280      1293858897920   7% /mnt/disk1
      |""".stripMargin
  val dfBOut2 =
    """
      |Filesystem     1B-blocks            Used          Available Use% Mounted on
      |/dev/vdb   1932735283200     97710505984      1835024777216   6% /mnt/disk2
      |""".stripMargin
  val dfBOut3 =
    """
      |Filesystem     1B-blocks            Used          Available Use% Mounted on
      |/dev/vda   1395864371200    102005473280      1293858897920   7% /mnt/disk3
      |""".stripMargin
  val dfBOut4 =
    """
      |Filesystem     1B-blocks            Used          Available Use% Mounted on
      |/dev/vdb   1932735283200     97710505984      1835024777216   6% /mnt/disk4
      |""".stripMargin
  val dfBOut5 =
    """
      |Filesystem     1B-blocks            Used          Available Use% Mounted on
      |/dev/vdb   1932735283200     97710505984      1835024777216   6% /mnt/disk5
      |""".stripMargin

  val dfBOut1DiskUsageInfo =
    DeviceMonitor.DiskUsageInfo(1395864371200L, 1293858897920L, 102005473280L, 7)
  val dfBOut2DiskUsageInfo =
    DeviceMonitor.DiskUsageInfo(1932735283200L, 1835024777216L, 97710505984L, 6)
  val dfBOut3DiskUsageInfo =
    DeviceMonitor.DiskUsageInfo(1395864371200L, 1293858897920L, 102005473280L, 7)
  val dfBOut4DiskUsageInfo =
    DeviceMonitor.DiskUsageInfo(1932735283200L, 1835024777216L, 97710505984L, 6)
  val dfBOut5DiskUsageInfo =
    DeviceMonitor.DiskUsageInfo(1932735283200L, 1835024777216L, 97710505984L, 6)

  val dirs = new jArrayList[File]()
  val workingDir1 = ListBuffer[File](new File("/mnt/disk1/data1"))
  val workingDir2 = ListBuffer[File](new File("/mnt/disk1/data2"))
  val workingDir3 = ListBuffer[File](new File("/mnt/disk2/data3"))
  val workingDir4 = ListBuffer[File](new File("/mnt/disk2/data4"))
  dirs.addAll(workingDir1.asJava)
  dirs.addAll(workingDir2.asJava)
  dirs.addAll(workingDir3.asJava)
  dirs.addAll(workingDir4.asJava)

  val dirs2 = new jArrayList[File]()
  dirs2.add(new File("/mnt/disk1/data1"))
  dirs2.add(new File("/mnt/disk2/data1"))
  dirs2.add(new File("/mnt/disk3/data1"))
  dirs2.add(new File("/mnt/disk4/data1"))
  dirs2.add(new File("/mnt/disk5/data1"))

  val conf = new CelebornConf()
  conf.set(WORKER_DISK_MONITOR_CHECK_INTERVAL.key, "3600s")
  val workerSource = new WorkerSource(conf)
  val workerSource2 = new WorkerSource(conf)

  val storageManager = mock[DeviceObserver]
  val storageManager2 = mock[DeviceObserver]

  var (deviceInfos, diskInfos): (
      java.util.Map[String, DeviceInfo],
      java.util.Map[String, DiskInfo]) = (null, null)
  var (deviceInfos2, diskInfos2): (
      java.util.Map[String, DeviceInfo],
      java.util.Map[String, DiskInfo]) = (null, null)

  // Non-existent paths make device names come from df instead of the test host's mounts.
  val missingMountInfo = Paths.get("/nonexistent/proc/self/mountinfo")
  val missingSysDevBlock = Paths.get("/nonexistent/sys/dev/block")

  withObjectMocked[org.apache.celeborn.common.util.Utils.type] {
    when(Utils.runCommand(dfCmd)) thenReturn dfOut
    when(Utils.runCommand(lsCmd)) thenReturn lsOut
    val (tdeviceInfos, tdiskInfos) = DeviceInfo.getDeviceAndDiskInfos(
      dirs.asScala.toArray.map(f =>
        (f, Long.MaxValue, 1, StorageInfo.Type.HDD)),
      conf,
      mountInfoPath = missingMountInfo,
      sysDevBlockDir = missingSysDevBlock)
    deviceInfos = tdeviceInfos
    diskInfos = tdiskInfos
    when(Utils.runCommand(dfCmd)) thenReturn dfOut2
    val (tdeviceInfos2, tdiskInfos2) =
      DeviceInfo.getDeviceAndDiskInfos(
        dirs2.asScala.toArray.map(f =>
          (f, Int.MaxValue.toLong, 8, StorageInfo.Type.SSD)),
        conf,
        mountInfoPath = missingMountInfo,
        sysDevBlockDir = missingSysDevBlock)
    deviceInfos2 = tdeviceInfos2
    diskInfos2 = tdiskInfos2
  }

  val deviceMonitor =
    new LocalDeviceMonitor(conf, storageManager, deviceInfos, diskInfos, workerSource)
  val deviceMonitor2 =
    new LocalDeviceMonitor(conf, storageManager2, deviceInfos2, diskInfos2, workerSource2)

  val vdaDeviceInfo = new DeviceInfo("vda")
  val vdbDeviceInfo = new DeviceInfo("vdb")

  test("init") {
    withObjectMocked[org.apache.celeborn.common.util.Utils.type] {
      withObjectMocked[org.apache.celeborn.service.deploy.worker.storage.DeviceMonitor.type] {
        when(Utils.runCommand(dfCmd)) thenReturn dfOut
        when(Utils.runCommand(lsCmd)) thenReturn lsOut

        when(DeviceMonitor.getDiskUsageInfos(diskInfos.get("/mnt/disk1"))).thenReturn(
          dfBOut1DiskUsageInfo)
        when(DeviceMonitor.getDiskUsageInfos(diskInfos.get("/mnt/disk2"))).thenReturn(
          dfBOut2DiskUsageInfo)

        deviceMonitor.init()

        assertEquals(2, deviceMonitor.observedDevices.size())

        assert(deviceMonitor.observedDevices.containsKey(vdaDeviceInfo))
        assert(deviceMonitor.observedDevices.containsKey(vdbDeviceInfo))

        assertEquals(deviceMonitor.observedDevices.get(vdaDeviceInfo).diskInfos.size, 1)
        assertEquals(deviceMonitor.observedDevices.get(vdbDeviceInfo).diskInfos.size, 1)

        assert(
          deviceMonitor.observedDevices.get(vdaDeviceInfo).diskInfos.containsKey("/mnt/disk1"))
        assert(
          deviceMonitor.observedDevices.get(vdbDeviceInfo).diskInfos.containsKey("/mnt/disk2"))

        assertEquals(
          deviceMonitor.observedDevices.get(vdaDeviceInfo).diskInfos.get("/mnt/disk1").dirs(0),
          new File("/mnt/disk1/data1"))
        assertEquals(
          deviceMonitor.observedDevices.get(vdaDeviceInfo).diskInfos.get("/mnt/disk1").dirs(1),
          new File("/mnt/disk1/data2"))
        assertEquals(
          deviceMonitor.observedDevices.get(vdbDeviceInfo).diskInfos.get("/mnt/disk2").dirs(0),
          new File("/mnt/disk2/data3"))
        assertEquals(
          deviceMonitor.observedDevices.get(vdbDeviceInfo).diskInfos.get("/mnt/disk2").dirs(1),
          new File("/mnt/disk2/data4"))

        assertEquals(deviceMonitor.observedDevices.get(vdaDeviceInfo).observers.size(), 1)
        assertEquals(deviceMonitor.observedDevices.get(vdbDeviceInfo).observers.size(), 1)
      }
    }
  }

  test("register/unregister/notify/report") {
    withObjectMocked[org.apache.celeborn.common.util.Utils.type] {
      withObjectMocked[org.apache.celeborn.service.deploy.worker.storage.DeviceMonitor.type] {
        when(Utils.runCommand(dfCmd)) thenReturn dfOut
        when(Utils.runCommand(lsCmd)) thenReturn lsOut

        when(DeviceMonitor.getDiskUsageInfos(diskInfos.get("/mnt/disk1"))).thenReturn(
          dfBOut1DiskUsageInfo)
        when(DeviceMonitor.getDiskUsageInfos(diskInfos.get("/mnt/disk2"))).thenReturn(
          dfBOut2DiskUsageInfo)

        deviceMonitor.init()

        val fw1 = mock[PartitionDataWriter]
        val fw2 = mock[PartitionDataWriter]
        val fw3 = mock[PartitionDataWriter]
        val fw4 = mock[PartitionDataWriter]

        val f1 = new File("/mnt/disk1/data1/f1")
        val f2 = new File("/mnt/disk1/data2/f2")
        val f3 = new File("/mnt/disk2/data3/f3")
        val f4 = new File("/mnt/disk2/data4/f4")
        when(fw1.getFilePath).thenReturn(f1.getAbsolutePath)
        when(fw2.getFilePath).thenReturn(f2.getAbsolutePath)
        when(fw3.getFilePath).thenReturn(f3.getAbsolutePath)
        when(fw4.getFilePath).thenReturn(f4.getAbsolutePath)

        deviceMonitor.registerFileWriter(fw1, f1.getAbsolutePath)
        deviceMonitor.registerFileWriter(fw2, f2.getAbsolutePath)
        deviceMonitor.registerFileWriter(fw3, f3.getAbsolutePath)
        deviceMonitor.registerFileWriter(fw4, f4.getAbsolutePath)

        assertEquals(deviceMonitor.observedDevices.get(vdaDeviceInfo).observers.size(), 3)
        assertEquals(deviceMonitor.observedDevices.get(vdbDeviceInfo).observers.size(), 3)
        assert(
          deviceMonitor.observedDevices.get(vdaDeviceInfo).observers.contains(storageManager))
        assert(deviceMonitor.observedDevices.get(vdaDeviceInfo).observers.contains(fw1))
        assert(deviceMonitor.observedDevices.get(vdaDeviceInfo).observers.contains(fw2))
        assert(
          deviceMonitor.observedDevices.get(vdbDeviceInfo).observers.contains(storageManager))
        assert(deviceMonitor.observedDevices.get(vdbDeviceInfo).observers.contains(fw3))
        assert(deviceMonitor.observedDevices.get(vdbDeviceInfo).observers.contains(fw4))

        deviceMonitor.unregisterFileWriter(fw1)
        deviceMonitor.unregisterFileWriter(fw3)
        assertEquals(deviceMonitor.observedDevices.get(vdaDeviceInfo).observers.size(), 2)
        assertEquals(deviceMonitor.observedDevices.get(vdbDeviceInfo).observers.size(), 2)
        assert(
          deviceMonitor.observedDevices.get(vdaDeviceInfo).observers.contains(storageManager))
        assert(deviceMonitor.observedDevices.get(vdaDeviceInfo).observers.contains(fw2))
        assert(
          deviceMonitor.observedDevices.get(vdbDeviceInfo).observers.contains(storageManager))
        assert(deviceMonitor.observedDevices.get(vdbDeviceInfo).observers.contains(fw4))

        val df1 = mock[LocalFlusher]
        val df2 = mock[LocalFlusher]
        val df3 = mock[LocalFlusher]
        val df4 = mock[LocalFlusher]

        when(df1.stopFlag).thenReturn(new AtomicBoolean(false))
        when(df2.stopFlag).thenReturn(new AtomicBoolean(false))
        when(df3.stopFlag).thenReturn(new AtomicBoolean(false))
        when(df4.stopFlag).thenReturn(new AtomicBoolean(false))

        when(df1.mountPoint).thenReturn("/mnt/disk1")
        when(df2.mountPoint).thenReturn("/mnt/disk1")
        when(df3.mountPoint).thenReturn("/mnt/disk2")
        when(df4.mountPoint).thenReturn("/mnt/disk2")

        deviceMonitor.registerFlusher(df1)
        deviceMonitor.registerFlusher(df2)
        deviceMonitor.registerFlusher(df3)
        deviceMonitor.registerFlusher(df4)
        assertEquals(deviceMonitor.observedDevices.get(vdaDeviceInfo).observers.size(), 4)
        assertEquals(deviceMonitor.observedDevices.get(vdbDeviceInfo).observers.size(), 4)
        assert(
          deviceMonitor.observedDevices.get(vdaDeviceInfo).observers.contains(storageManager))
        assert(deviceMonitor.observedDevices.get(vdaDeviceInfo).observers.contains(df1))
        assert(deviceMonitor.observedDevices.get(vdaDeviceInfo).observers.contains(df2))
        assert(
          deviceMonitor.observedDevices.get(vdbDeviceInfo).observers.contains(storageManager))
        assert(deviceMonitor.observedDevices.get(vdbDeviceInfo).observers.contains(df3))
        assert(deviceMonitor.observedDevices.get(vdbDeviceInfo).observers.contains(df4))

        deviceMonitor.unregisterFlusher(df1)
        deviceMonitor.unregisterFlusher(df3)
        assertEquals(deviceMonitor.observedDevices.get(vdaDeviceInfo).observers.size(), 3)
        assertEquals(deviceMonitor.observedDevices.get(vdbDeviceInfo).observers.size(), 3)
        assert(
          deviceMonitor.observedDevices.get(vdaDeviceInfo).observers.contains(storageManager))
        assert(deviceMonitor.observedDevices.get(vdaDeviceInfo).observers.contains(df2))
        assert(
          deviceMonitor.observedDevices.get(vdbDeviceInfo).observers.contains(storageManager))
        assert(deviceMonitor.observedDevices.get(vdbDeviceInfo).observers.contains(df4))

        when(fw2.notifyError("vda", DiskStatus.CRITICAL_ERROR))
          .thenAnswer((a: String, b: List[File]) => {
            deviceMonitor.unregisterFileWriter(fw2)
          })
        when(fw4.notifyError("vdb", DiskStatus.CRITICAL_ERROR))
          .thenAnswer((a: String, b: List[File]) => {
            deviceMonitor.unregisterFileWriter(fw4)
          })
        when(df2.notifyError("vda", DiskStatus.CRITICAL_ERROR))
          .thenAnswer((a: String, b: List[File]) => {
            df2.stopFlag.set(true)
          })
        when(df4.notifyError("vdb", DiskStatus.CRITICAL_ERROR))
          .thenAnswer((a: String, b: List[File]) => {
            df4.stopFlag.set(true)
          })

        deviceMonitor.observedDevices
          .get(vdaDeviceInfo)
          .notifyObserversOnError(List("/mnt/disk1"), DiskStatus.IO_HANG)
        deviceMonitor.observedDevices
          .get(vdbDeviceInfo)
          .notifyObserversOnError(List("/mnt/disk2"), DiskStatus.IO_HANG)
        assertEquals(deviceMonitor.observedDevices.get(vdaDeviceInfo).observers.size(), 3)
        assertEquals(deviceMonitor.observedDevices.get(vdbDeviceInfo).observers.size(), 3)
        assert(
          deviceMonitor.observedDevices.get(vdaDeviceInfo).observers.contains(storageManager))
        assert(deviceMonitor.observedDevices.get(vdaDeviceInfo).observers.contains(df2))
        assert(
          deviceMonitor.observedDevices.get(vdbDeviceInfo).observers.contains(storageManager))
        assert(deviceMonitor.observedDevices.get(vdbDeviceInfo).observers.contains(df4))

        deviceMonitor.registerFileWriter(fw1, f1.getAbsolutePath)
        deviceMonitor.registerFileWriter(fw2, f2.getAbsolutePath)
        deviceMonitor.registerFileWriter(fw3, f3.getAbsolutePath)
        deviceMonitor.registerFileWriter(fw4, f4.getAbsolutePath)

        assertEquals(deviceMonitor.observedDevices.get(vdaDeviceInfo).observers.size(), 4)
        assertEquals(deviceMonitor.observedDevices.get(vdbDeviceInfo).observers.size(), 4)
      }
    }
  }

  test("tryWithTimeoutAndCallback") {
    val pool = Option(DeviceMonitor.deviceCheckThreadPool).getOrElse {
      // Initialize a temporary pool for test
      ThreadUtils.newDaemonCachedThreadPool("test-worker-device-checker")
    }

    val fn = (i: Int) => {
      0 until 100 foreach (x => {
        // scalastyle:off println
        println(i + Thread.currentThread().getName)
        Thread.sleep(2000)
        // scalastyle:on println
      })
      true
    }
    0 until 3 foreach (i => {
      val result = Utils.tryWithTimeoutAndCallback({
        fn(i)
      })(false)(pool, 1000)
      assert(!result)
    })
    pool.shutdownNow()
  }

  test("monitor non-critical error metrics") {
    withObjectMocked[org.apache.celeborn.common.util.Utils.type] {
      withObjectMocked[org.apache.celeborn.service.deploy.worker.storage.DeviceMonitor.type] {
        when(Utils.runCommand(dfCmd)) thenReturn dfOut
        when(Utils.runCommand(lsCmd)) thenReturn lsOut

        when(DeviceMonitor.getDiskUsageInfos(diskInfos.get("/mnt/disk1"))).thenReturn(
          dfBOut1DiskUsageInfo)
        when(DeviceMonitor.getDiskUsageInfos(diskInfos.get("/mnt/disk2"))).thenReturn(
          dfBOut2DiskUsageInfo)

        deviceMonitor.init()

        val device1 = deviceMonitor.observedDevices.values().asScala.head
        val mountPoints1 = device1.diskInfos.keySet().asScala.toList

        device1.notifyObserversOnNonCriticalError(mountPoints1, DiskStatus.READ_OR_WRITE_FAILURE)
        device1.notifyObserversOnNonCriticalError(mountPoints1, DiskStatus.IO_HANG)
        val deviceMonitorMetrics =
          workerSource.gauges().filter(_.name.startsWith("Device_" + device1.deviceInfo.name))
            .sortBy(_.name)

        assertEquals("Device_vda_IoHang_Count", deviceMonitorMetrics.head.name)
        assertEquals("Device_vda_ReadOrWriteFailure_Count", deviceMonitorMetrics.last.name)
        assertEquals(1, deviceMonitorMetrics.head.gauge.getValue)
        assertEquals(1, deviceMonitorMetrics.last.gauge.getValue)

        device1.notifyObserversOnNonCriticalError(mountPoints1, DiskStatus.READ_OR_WRITE_FAILURE)
        device1.notifyObserversOnNonCriticalError(mountPoints1, DiskStatus.IO_HANG)
        assertEquals(2, deviceMonitorMetrics.head.gauge.getValue)
        assertEquals(2, deviceMonitorMetrics.last.gauge.getValue)
      }
    }
  }

  test("monitor device usage metrics") {

    withObjectMocked[org.apache.celeborn.service.deploy.worker.storage.DeviceMonitor.type] {
      when(DeviceMonitor.getDiskUsageInfos(diskInfos2.get("/mnt/disk1"))).thenReturn(
        dfBOut1DiskUsageInfo)
      when(DeviceMonitor.getDiskUsageInfos(diskInfos2.get("/mnt/disk2"))).thenReturn(
        dfBOut2DiskUsageInfo)
      when(DeviceMonitor.getDiskUsageInfos(diskInfos2.get("/mnt/disk3"))).thenReturn(
        dfBOut3DiskUsageInfo)
      when(DeviceMonitor.getDiskUsageInfos(diskInfos2.get("/mnt/disk4"))).thenReturn(
        dfBOut4DiskUsageInfo)
      when(DeviceMonitor.getDiskUsageInfos(diskInfos2.get("/mnt/disk5"))).thenReturn(
        dfBOut5DiskUsageInfo)

      deviceMonitor2.init()

      val metrics1 = workerSource2.gauges().filter(
        _.name.startsWith(WorkerSource.DEVICE_OS_TOTAL_CAPACITY)).sortBy(_.labels("device"))
      val metrics2 = workerSource2.gauges().filter(
        _.name.startsWith(WorkerSource.DEVICE_OS_FREE_CAPACITY)).sortBy(_.labels("device"))
      val metrics3 = workerSource2.gauges().filter(
        _.name.startsWith(WorkerSource.DEVICE_CELEBORN_TOTAL_CAPACITY)).sortBy(_.labels("device"))
      val metrics4 = workerSource2.gauges().filter(
        _.name.startsWith(WorkerSource.DEVICE_CELEBORN_FREE_CAPACITY)).sortBy(_.labels("device"))

      assertEquals("vda", metrics1.head.labels("device"))
      assertEquals(1395864371200L, metrics1.head.gauge.getValue)
      assertEquals("vdb", metrics1.last.labels("device"))
      assertEquals(1932735283200L, metrics1.last.gauge.getValue)

      assertEquals("vda", metrics2.head.labels("device"))
      assertEquals(1293858897920L, metrics2.head.gauge.getValue)
      assertEquals("vdb", metrics2.last.labels("device"))
      assertEquals(1835024777216L, metrics2.last.gauge.getValue)

      assertEquals("vda", metrics3.head.labels("device"))
      assertEquals(Int.MaxValue.toLong * 2, metrics3.head.gauge.getValue)
      assertEquals("vdb", metrics3.last.labels("device"))
      assertEquals(Int.MaxValue.toLong * 3, metrics3.last.gauge.getValue)

      // test if metrics will change when disk usage change
      diskInfos2.values().asScala.foreach(diskInfo => diskInfo.setUsableSpace(1024))
      assertEquals("vda", metrics4.head.labels("device"))
      assertEquals(1024L * 2, metrics4.head.gauge.getValue)
      assertEquals("vdb", metrics4.last.labels("device"))
      assertEquals(1024L * 3, metrics4.last.gauge.getValue)

      val dfBOut6DiskUsageInfo =
        DeviceMonitor.DiskUsageInfo(1395864371200L, 1264867868672L, 130996502528L, 9)
      when(DeviceMonitor.getDiskUsageInfos(diskInfos2.get("/mnt/disk1"))).thenReturn(
        dfBOut6DiskUsageInfo)
      assertEquals(1264867868672L, metrics2.head.gauge.getValue)
    }
  }

  test("monitor disk status metrics") {
    withObjectMocked[org.apache.celeborn.service.deploy.worker.storage.DeviceMonitor.type] {
      when(DeviceMonitor.getDiskUsageInfos(diskInfos2.get("/mnt/disk1"))).thenReturn(
        dfBOut1DiskUsageInfo)
      when(DeviceMonitor.getDiskUsageInfos(diskInfos2.get("/mnt/disk2"))).thenReturn(
        dfBOut2DiskUsageInfo)
      when(DeviceMonitor.getDiskUsageInfos(diskInfos2.get("/mnt/disk3"))).thenReturn(
        dfBOut3DiskUsageInfo)
      when(DeviceMonitor.getDiskUsageInfos(diskInfos2.get("/mnt/disk4"))).thenReturn(
        dfBOut4DiskUsageInfo)
      when(DeviceMonitor.getDiskUsageInfos(diskInfos2.get("/mnt/disk5"))).thenReturn(
        dfBOut5DiskUsageInfo)

      deviceMonitor2.init()

      val unhealthyDiskCountMetrics =
        workerSource2.gauges().filter(_.name == WorkerSource.UNHEALTHY_DISK_COUNT)
      assertEquals(1, unhealthyDiskCountMetrics.size)
      assertEquals(0, unhealthyDiskCountMetrics.head.gauge.getValue)

      val diskStatusMetrics = workerSource2.gauges()
        .filter(_.name == WorkerSource.DISK_STATUS)
        .sortBy(_.labels("mountpoint"))
      assertEquals(5, diskStatusMetrics.size)
      diskStatusMetrics.foreach { m =>
        assertEquals(DiskStatus.HEALTHY.getValue, m.gauge.getValue)
      }

      // mark one disk unhealthy, only its own gauge and the aggregate count should change
      diskInfos2.get("/mnt/disk3").setStatus(DiskStatus.READ_OR_WRITE_FAILURE)
      assertEquals(1, unhealthyDiskCountMetrics.head.gauge.getValue)
      diskStatusMetrics.foreach { m =>
        if (m.labels("mountpoint") == "/mnt/disk3") {
          assertEquals(DiskStatus.READ_OR_WRITE_FAILURE.getValue, m.gauge.getValue)
        } else {
          assertEquals(DiskStatus.HEALTHY.getValue, m.gauge.getValue)
        }
      }

      // recover, the aggregate count should drop back to 0
      diskInfos2.get("/mnt/disk3").setStatus(DiskStatus.HEALTHY)
      assertEquals(0, unhealthyDiskCountMetrics.head.gauge.getValue)
    }
  }

  val dfMapperOut =
    """
      |Filesystem      Size  Used Avail  Use% Mounted on
      |/dev/vda1       118G   43G   71G   38% /
      |/dev/mapper/vg0-lv0  1.8T   91G  1.7T    6% /mnt/disk1
      |/dev/mapper/vg1-lv1  1.8T   91G  1.7T    6% /mnt/disk2
      |""".stripMargin
  val dfVgLvOut =
    """
      |Filesystem      Size  Used Avail  Use% Mounted on
      |/dev/vda1       118G   43G   71G   38% /
      |/dev/vg0/lv0    1.8T   91G  1.7T    6% /mnt/disk1
      |/dev/vg1/lv1    1.8T   91G  1.7T    6% /mnt/disk2
      |""".stripMargin
  val dfPartitionOut =
    """
      |Filesystem      Size  Used Avail  Use% Mounted on
      |/dev/vda1       118G   43G   71G   38% /
      |/dev/disk/by-label/data1  1.8T   91G  1.7T    6% /mnt/disk1
      |/dev/disk/by-label/data2  1.8T   91G  1.7T    6% /mnt/disk2
      |""".stripMargin
  val lsMapperOut = "loop0  loop1  vda  vdb  dm-0  dm-1"
  val mountInfoOut =
    """22 1 252:1 / / rw,relatime shared:1 - ext4 /dev/vda1 rw
      |30 22 253:0 / /mnt/disk1 rw,relatime shared:2 - xfs /dev/mapper/vg0-lv0 rw
      |31 22 253:1 / /mnt/disk2 rw,relatime shared:3 - xfs /dev/mapper/vg1-lv1 rw
      |""".stripMargin
  val partitionMountInfoOut =
    """22 1 252:1 / / rw,relatime shared:1 - ext4 /dev/vda1 rw
      |30 22 252:17 / /mnt/disk1 rw,relatime shared:2 - xfs /dev/vdb1 rw
      |31 22 252:18 / /mnt/disk2 rw,relatime shared:3 - xfs /dev/vdb2 rw
      |""".stripMargin
  val sysDevBlockLinks: Seq[(String, String)] = Seq(
    "252:0" -> "../../devices/pci0000:00/0000:00:04.0/virtio1/block/vda",
    "252:1" -> "../../devices/pci0000:00/0000:00:04.0/virtio1/block/vda/vda1",
    "252:16" -> "../../devices/pci0000:00/0000:00:05.0/virtio2/block/vdb",
    "252:17" -> "../../devices/pci0000:00/0000:00:05.0/virtio2/block/vdb/vdb1",
    "252:18" -> "../../devices/pci0000:00/0000:00:05.0/virtio2/block/vdb/vdb2",
    "253:0" -> "../../devices/virtual/block/dm-0",
    "253:1" -> "../../devices/virtual/block/dm-1")

  private def getDeviceAndDiskInfosWith(
      df: String,
      mountInfo: Option[String],
      sysDevBlock: Seq[(String, String)])
      : (java.util.Map[String, DeviceInfo], java.util.Map[String, DiskInfo]) = {
    val root = Files.createTempDirectory("celeborn-device-info")
    try {
      val mountInfoPath = root.resolve("mountinfo")
      mountInfo.foreach(content => Files.write(mountInfoPath, content.getBytes(UTF_8)))
      val sysDevBlockDir = Files.createDirectory(root.resolve("sys-dev-block"))
      sysDevBlock.foreach { case (majorMinor, target) =>
        Files.createSymbolicLink(sysDevBlockDir.resolve(majorMinor), Paths.get(target))
      }
      var result: (java.util.Map[String, DeviceInfo], java.util.Map[String, DiskInfo]) = null
      withObjectMocked[org.apache.celeborn.common.util.Utils.type] {
        when(Utils.runCommand(dfCmd)) thenReturn df
        when(Utils.runCommand(lsCmd)) thenReturn lsMapperOut
        result = DeviceInfo.getDeviceAndDiskInfos(
          dirs.asScala.toArray.map(f => (f, Long.MaxValue, 1, StorageInfo.Type.HDD)),
          conf,
          mountInfoPath = mountInfoPath,
          sysDevBlockDir = sysDevBlockDir)
      }
      result
    } finally {
      JavaUtils.deleteRecursively(root.toFile)
    }
  }

  private def assertDmDevicesResolved(
      deviceInfos: java.util.Map[String, DeviceInfo],
      diskInfos: java.util.Map[String, DiskInfo]): Unit = {
    assertEquals(2, deviceInfos.size())
    val dm0DeviceInfo = deviceInfos.get("dm-0")
    val dm1DeviceInfo = deviceInfos.get("dm-1")
    assert(dm0DeviceInfo != null && dm0DeviceInfo.deviceStatAvailable)
    assert(dm1DeviceInfo != null && dm1DeviceInfo.deviceStatAvailable)
    assertEquals(dm0DeviceInfo, diskInfos.get("/mnt/disk1").deviceInfo)
    assertEquals(dm1DeviceInfo, diskInfos.get("/mnt/disk2").deviceInfo)
  }

  test("device mapper mounts resolve to dm block devices by major:minor") {
    val (dmDeviceInfos, dmDiskInfos) =
      getDeviceAndDiskInfosWith(dfMapperOut, Some(mountInfoOut), sysDevBlockLinks)
    assertDmDevicesResolved(dmDeviceInfos, dmDiskInfos)
  }

  test("LVM VG/LV mounts resolve to dm block devices by major:minor") {
    val (dmDeviceInfos, dmDiskInfos) =
      getDeviceAndDiskInfosWith(dfVgLvOut, Some(mountInfoOut), sysDevBlockLinks)
    assertDmDevicesResolved(dmDeviceInfos, dmDiskInfos)
  }

  test("partition mounts via udev aliases resolve to parent block device by major:minor") {
    val (partDeviceInfos, partDiskInfos) =
      getDeviceAndDiskInfosWith(dfPartitionOut, Some(partitionMountInfoOut), sysDevBlockLinks)
    assertEquals(1, partDeviceInfos.size())
    val vdbDeviceInfo = partDeviceInfos.get("vdb")
    assert(vdbDeviceInfo != null && vdbDeviceInfo.deviceStatAvailable)
    assertEquals(vdbDeviceInfo, partDiskInfos.get("/mnt/disk1").deviceInfo)
    assertEquals(vdbDeviceInfo, partDiskInfos.get("/mnt/disk2").deviceInfo)
  }

  test("mounts without a block device major:minor fall back to df device name") {
    val (dmDeviceInfos, dmDiskInfos) = getDeviceAndDiskInfosWith(
      dfMapperOut,
      Some(mountInfoOut),
      sysDevBlockLinks.filterNot(_._1 == "253:1"))
    val dm0DeviceInfo = dmDeviceInfos.get("dm-0")
    assert(dm0DeviceInfo != null && dm0DeviceInfo.deviceStatAvailable)
    assertEquals(dm0DeviceInfo, dmDiskInfos.get("/mnt/disk1").deviceInfo)
    val unresolvedDeviceInfo = dmDeviceInfos.get("vg1-lv1")
    assert(unresolvedDeviceInfo != null && !unresolvedDeviceInfo.deviceStatAvailable)
    assertEquals(unresolvedDeviceInfo, dmDiskInfos.get("/mnt/disk2").deviceInfo)
  }

  test("unreadable mountinfo falls back to df device names") {
    val (dmDeviceInfos, dmDiskInfos) =
      getDeviceAndDiskInfosWith(dfMapperOut, None, sysDevBlockLinks)
    assertEquals(2, dmDeviceInfos.size())
    val vg0DeviceInfo = dmDeviceInfos.get("vg0-lv0")
    val vg1DeviceInfo = dmDeviceInfos.get("vg1-lv1")
    assert(vg0DeviceInfo != null && !vg0DeviceInfo.deviceStatAvailable)
    assert(vg1DeviceInfo != null && !vg1DeviceInfo.deviceStatAvailable)
    assertEquals(vg0DeviceInfo, dmDiskInfos.get("/mnt/disk1").deviceInfo)
    assertEquals(vg1DeviceInfo, dmDiskInfos.get("/mnt/disk2").deviceInfo)
  }
}

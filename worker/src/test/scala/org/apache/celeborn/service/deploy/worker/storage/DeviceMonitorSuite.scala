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
import java.nio.charset.{Charset, StandardCharsets}
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files
import java.util.{ArrayList => jArrayList}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}

import scala.collection.JavaConverters._
import scala.collection.mutable.ListBuffer

import org.apache.log4j.Level
import org.junit.Assert.assertEquals
import org.mockito.MockitoSugar._

import org.apache.celeborn.CelebornFunSuite
import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.CelebornConf.WORKER_DISK_MONITOR_CHECK_INTERVAL
import org.apache.celeborn.common.meta.{DeviceInfo, DiskInfo, DiskStatus}
import org.apache.celeborn.common.metrics.source.ThreadPoolSource
import org.apache.celeborn.common.protocol.StorageInfo
import org.apache.celeborn.common.util.{CelebornExitKind, JavaUtils, ThreadUtils, Utils}
import org.apache.celeborn.service.deploy.worker.WorkerSource

class DeviceMonitorSuite extends CelebornFunSuite {
  val dfCmd = "df -aP"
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

  private val monitorHost: FakeHost = new FakeHost()
    .addDevice("vda", "252:0")
    .addDevice("vdb", "252:16")
    .writeMountInfo(Seq(
      MountLine(30, 1, "252:0", "/mnt/disk1", "/dev/vda"),
      MountLine(31, 1, "252:16", "/mnt/disk2", "/dev/vdb"),
      MountLine(32, 1, "252:0", "/mnt/disk3", "/dev/vda"),
      MountLine(33, 1, "252:16", "/mnt/disk4", "/dev/vdb"),
      MountLine(34, 1, "252:16", "/mnt/disk5", "/dev/vdb")))

  override def afterAll(): Unit = {
    try monitorHost.delete()
    finally super.afterAll()
  }

  val conf = monitorHost.conf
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

  withObjectMocked[org.apache.celeborn.common.util.Utils.type] {
    when(Utils.runCommand(dfCmd)) thenReturn dfOut
    val (tdeviceInfos, tdiskInfos) = DeviceInfo.getDeviceAndDiskInfos(
      dirs.asScala.toArray.map(f =>
        (f, Long.MaxValue, 1, StorageInfo.Type.HDD)),
      conf,
      mountInfoPath = monitorHost.mountInfoPath,
      pathCharset = UTF_8)
    deviceInfos = tdeviceInfos
    diskInfos = tdiskInfos
    when(Utils.runCommand(dfCmd)) thenReturn dfOut2
    val (tdeviceInfos2, tdiskInfos2) =
      DeviceInfo.getDeviceAndDiskInfos(
        dirs2.asScala.toArray.map(f =>
          (f, Int.MaxValue.toLong, 8, StorageInfo.Type.SSD)),
        conf,
        mountInfoPath = monitorHost.mountInfoPath,
        pathCharset = UTF_8)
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

  private val rootMount = MountLine(22, 1, "252:1", "/", "/dev/vda1")

  private val mapperMountInfo = Seq(
    rootMount,
    MountLine(30, 22, "253:0", "/mnt/disk1", "/dev/mapper/vg0-lv0"),
    MountLine(31, 22, "253:1", "/mnt/disk2", "/dev/mapper/vg1-lv1"))

  private val dfMapperOut =
    """
      |Filesystem      Size  Used Avail  Use% Mounted on
      |/dev/vda1           1000  400  600  40% /
      |/dev/mapper/vg0-lv0 2000  120 1880   6% /mnt/disk1
      |/dev/mapper/vg1-lv1 2000  120 1880   6% /mnt/disk2
      |""".stripMargin

  private def withFakeHost(f: FakeHost => Unit): Unit = {
    val host = new FakeHost
    try f(host)
    finally host.delete()
  }

  private def assertDiskOnDevice(
      deviceInfos: java.util.Map[String, DeviceInfo],
      diskInfos: java.util.Map[String, DiskInfo],
      mountPoint: String,
      deviceName: String,
      deviceStatAvailable: Boolean = true): Unit = {
    val deviceInfo = deviceInfos.get(deviceName)
    assert(deviceInfo != null, s"$deviceName not in $deviceInfos")
    assertEquals(deviceStatAvailable, deviceInfo.deviceStatAvailable)
    val diskInfo = diskInfos.get(mountPoint)
    assert(diskInfo != null, s"$mountPoint not in $diskInfos")
    assertEquals(deviceInfo, diskInfo.deviceInfo)
  }

  private def assertDmDevicesResolved(
      deviceInfos: java.util.Map[String, DeviceInfo],
      diskInfos: java.util.Map[String, DiskInfo]): Unit = {
    assertEquals(2, deviceInfos.size())
    assertEquals(2, diskInfos.size())
    assertDiskOnDevice(deviceInfos, diskInfos, "/mnt/disk1", "dm-0")
    assertDiskOnDevice(deviceInfos, diskInfos, "/mnt/disk2", "dm-1")
  }

  test("device mapper mounts resolve to dm block devices by major:minor") {
    withFakeHost { host =>
      host
        .addDevice("vda", "252:0")
        .addDevice("dm-0", "253:0")
        .addDevice("dm-1", "253:1")
        .writeMountInfo(mapperMountInfo)
      val (deviceInfos, diskInfos) = host.discover(dirs.asScala.toSeq)
      assertDmDevicesResolved(deviceInfos, diskInfos)
    }
  }

  test("LVM VG/LV mounts resolve to dm block devices by major:minor") {
    withFakeHost { host =>
      host
        .addDevice("vda", "252:0")
        .addDevice("dm-0", "253:0")
        .addDevice("dm-1", "253:1")
        .writeMountInfo(Seq(
          rootMount,
          MountLine(30, 22, "253:0", "/mnt/disk1", "/dev/vg0/lv0"),
          MountLine(31, 22, "253:1", "/mnt/disk2", "/dev/vg1/lv1")))
      val (deviceInfos, diskInfos) = host.discover(dirs.asScala.toSeq)
      assertDmDevicesResolved(deviceInfos, diskInfos)
    }
  }

  test("partition mounts via udev aliases resolve to parent block device by major:minor") {
    withFakeHost { host =>
      host
        .addDevice("vda", "252:0")
        .addDevice("vdb", "252:16", partitions = Seq("vdb1" -> "252:17", "vdb2" -> "252:18"))
        .writeMountInfo(Seq(
          rootMount,
          MountLine(30, 22, "252:17", "/mnt/disk1", "/dev/disk/by-label/data1"),
          MountLine(31, 22, "252:18", "/mnt/disk2", "/dev/disk/by-label/data2")))
      val (deviceInfos, diskInfos) = host.discover(dirs.asScala.toSeq)
      assertEquals(1, deviceInfos.size())
      assertDiskOnDevice(deviceInfos, diskInfos, "/mnt/disk1", "vdb")
      assertDiskOnDevice(deviceInfos, diskInfos, "/mnt/disk2", "vdb")
    }
  }

  test("NVMe partition resolves to parent block device by major:minor") {
    withFakeHost { host =>
      host
        .addDevice("vda", "252:0")
        .addDevice("nvme0n1", "259:0", partitions = Seq("nvme0n1p1" -> "259:1"))
        .writeMountInfo(Seq(
          rootMount,
          MountLine(30, 22, "259:1", "/mnt/disk1", "/dev/disk/by-uuid/xxx")))
      val (deviceInfos, diskInfos) = host.discover(Seq(new File("/mnt/disk1/data1")))
      assertEquals(1, deviceInfos.size())
      assertDiskOnDevice(deviceInfos, diskInfos, "/mnt/disk1", "nvme0n1")
    }
  }

  test("md partition resolves to parent, whole-device dm is not a partition") {
    withFakeHost { host =>
      host
        .addDevice("vda", "252:0")
        .addDevice("md0", "9:0", partitions = Seq("md0p1" -> "259:2"))
        .addDevice("dm-0", "253:0")
        // a kpartx-style dm is a flat whole device with its own dev file, not a
        // partition of the dm it maps a slice of
        .addDevice("dm-2", "253:2")
        .writeMountInfo(Seq(
          rootMount,
          MountLine(30, 22, "259:2", "/mnt/disk1", "/dev/md0p1"),
          MountLine(31, 22, "253:2", "/mnt/disk2", "/dev/mapper/kpartx")))
      val (deviceInfos, diskInfos) = host.discover(dirs.asScala.toSeq)
      assertDiskOnDevice(deviceInfos, diskInfos, "/mnt/disk1", "md0")
      assertDiskOnDevice(deviceInfos, diskInfos, "/mnt/disk2", "dm-2")
    }
  }

  test("LVM on a partition: slaves link does not turn the partition into a dm partition") {
    withFakeHost { host =>
      host
        .addDevice("sda", "8:0", partitions = Seq("sda1" -> "8:1"))
        .addDevice("dm-0", "253:0")
        // dm-0 is an LV on sda1: dm-0/slaves/sda1 -> sda/sda1, sda/sda1/holders/dm-0 -> dm-0
        .addSlaveLink("dm-0", "sda/sda1")
        .writeMountInfo(Seq(
          rootMount,
          MountLine(30, 22, "8:1", "/mnt/disk1", "/dev/sda1"),
          MountLine(31, 22, "253:0", "/mnt/disk2", "/dev/mapper/vg0-lv0")))
      val (deviceInfos, diskInfos) = host.discover(dirs.asScala.toSeq)
      assertDiskOnDevice(deviceInfos, diskInfos, "/mnt/disk1", "sda")
      assertDiskOnDevice(deviceInfos, diskInfos, "/mnt/disk2", "dm-0")
      assert(!deviceInfos.containsKey("sda1"))
    }
  }

  test("symlinked subdirectory with a partition file is not a partition") {
    withFakeHost { host =>
      host
        .addDevice("sda", "8:0", partitions = Seq("sda1" -> "8:1"))
        .addDevice("dm-0", "253:0")
      // dm-0/<name> is a symlink into another device's partition dir, as under
      // slaves/ or holders/; it must not count as a dm-0 partition
      Files.createSymbolicLink(
        host.devicesDir.resolve("dm-0").resolve("sda1"),
        host.devicesDir.resolve("sda").resolve("sda1"))
      host.writeMountInfo(Seq(
        rootMount,
        MountLine(30, 22, "8:1", "/mnt/disk1", "/dev/sda1"),
        MountLine(31, 22, "253:0", "/mnt/disk2", "/dev/mapper/vg0-lv0")))
      val (deviceInfos, diskInfos) = host.discover(dirs.asScala.toSeq)
      assertDiskOnDevice(deviceInfos, diskInfos, "/mnt/disk1", "sda")
      assertDiskOnDevice(deviceInfos, diskInfos, "/mnt/disk2", "dm-0")
      assert(!deviceInfos.containsKey("sda1"))
    }
  }

  test("subdir with dev but no partition file is not a partition") {
    withFakeHost { host =>
      host
        .addDevice("vda", "252:0")
        .addDevice("vdb", "252:16")
      // e.g. a queue/ or trace/ subdir that happens to hold a dev-looking file
      val sub = Files.createDirectories(host.devicesDir.resolve("vdb").resolve("trace"))
      Files.write(sub.resolve("dev"), "259:9".getBytes(StandardCharsets.US_ASCII))
      host.writeMountInfo(Seq(
        rootMount,
        MountLine(30, 22, "259:9", "/mnt/disk1", "/dev/odd")))
      val (deviceInfos, diskInfos) = host.discover(Seq(new File("/mnt/disk1/data1")))
      assertDiskOnDevice(
        deviceInfos,
        diskInfos,
        "/mnt/disk1",
        "odd@259:9",
        deviceStatAvailable = false)
    }
  }

  test("dev file content variants") {
    withFakeHost { host =>
      host
        .addDevice("vda", "252:0")
        .addDevice("dm-0", "253:0", devContent = Some(" 253:0 \n"))
        .addDevice("dm-1", "253:1", devContent = Some("garbage"))
        .addDevice("dm-2", "253:2", devContent = None)
      // dev file absent entirely
      JavaUtils.deleteRecursively(host.devicesDir.resolve("dm-2").resolve("dev").toFile)
      host.writeMountInfo(Seq(
        rootMount,
        MountLine(30, 22, "253:0", "/mnt/disk1", "/dev/mapper/vg0-lv0"),
        MountLine(31, 22, "253:1", "/mnt/disk2", "/dev/mapper/vg1-lv1"),
        MountLine(32, 22, "253:2", "/mnt/disk3", "/dev/mapper/vg2-lv2")))
      val (deviceInfos, diskInfos) = host.discover(Seq(
        new File("/mnt/disk1/data1"),
        new File("/mnt/disk2/data1"),
        new File("/mnt/disk3/data1")))
      assertDiskOnDevice(deviceInfos, diskInfos, "/mnt/disk1", "dm-0")
      assertDiskOnDevice(
        deviceInfos,
        diskInfos,
        "/mnt/disk2",
        "vg1-lv1@253:1",
        deviceStatAvailable = false)
      assertDiskOnDevice(
        deviceInfos,
        diskInfos,
        "/mnt/disk3",
        "vg2-lv2@253:2",
        deviceStatAvailable = false)
    }
  }

  test("duplicate major:minor under two entries: sorted first wins, one WARN") {
    withFakeHost { host =>
      host
        .addDevice("vda", "252:0")
        .addDevice("md0", "253:0")
        .addDevice("dm-0", "253:0")
        .writeMountInfo(Seq(
          rootMount,
          MountLine(30, 22, "253:0", "/mnt/disk1", "/dev/mapper/vg0-lv0")))
      var discovered: (java.util.Map[String, DeviceInfo], java.util.Map[String, DiskInfo]) = null
      val appender = new LogAppender("duplicate dev")
      withLogAppender(appender) {
        discovered = host.discover(Seq(new File("/mnt/disk1/data1")))
      }
      // sorted order: dm-0 before md0
      assertDiskOnDevice(discovered._1, discovered._2, "/mnt/disk1", "dm-0")
      val warnings = appender.loggingEvents.filter(event =>
        event.getLevel == Level.WARN &&
          event.getRenderedMessage.contains("publish device 253:0"))
      assertEquals(warnings.map(_.getRenderedMessage).mkString("\n"), 1, warnings.size)
      assert(warnings.head.getRenderedMessage.contains("dm-0") &&
        warnings.head.getRenderedMessage.contains("md0"))
    }
  }

  test("dev file under devices/ but no block entry is not resolved") {
    withFakeHost { host =>
      host
        .addDevice("vda", "252:0")
        .addDevice("dm-0", "253:0")
      // orphan: present under devices/ but not listed under sys/block
      val orphan = Files.createDirectories(host.devicesDir.resolve("dm-9"))
      Files.write(orphan.resolve("dev"), "253:9".getBytes(StandardCharsets.US_ASCII))
      host.writeMountInfo(Seq(
        rootMount,
        MountLine(30, 22, "253:9", "/mnt/disk1", "/dev/mapper/orphan")))
      val (deviceInfos, diskInfos) = host.discover(Seq(new File("/mnt/disk1/data1")))
      assertDiskOnDevice(
        deviceInfos,
        diskInfos,
        "/mnt/disk1",
        "orphan@253:9",
        deviceStatAvailable = false)
    }
  }

  test("source dm-10 resolves nothing: named dm-10@253:10, never attributed to dm-1") {
    withFakeHost { host =>
      host
        .addDevice("vda", "252:0")
        .addDevice("dm-1", "253:1")
        .writeMountInfo(Seq(
          rootMount,
          MountLine(30, 22, "253:10", "/mnt/disk1", "/dev/dm-10")))
      val (deviceInfos, diskInfos) = host.discover(Seq(new File("/mnt/disk1/data1")))
      assertEquals(1, deviceInfos.size())
      assert(!deviceInfos.containsKey("dm-1"))
      assertDiskOnDevice(
        deviceInfos,
        diskInfos,
        "/mnt/disk1",
        "dm-10@253:10",
        deviceStatAvailable = false)
    }
  }

  test("source alias equal to a real device name still gets the unresolved name") {
    withFakeHost { host =>
      host
        .addDevice("vda", "252:0")
        .writeMountInfo(Seq(
          rootMount,
          MountLine(30, 22, "252:0", "/mnt/disk0", "/dev/vda"),
          MountLine(31, 22, "253:5", "/mnt/disk1", "/dev/vg0/vda")))
      val (deviceInfos, diskInfos) = host.discover(Seq(
        new File("/mnt/disk0/data1"),
        new File("/mnt/disk1/data1")))
      assertEquals(2, deviceInfos.size())
      assertDiskOnDevice(deviceInfos, diskInfos, "/mnt/disk0", "vda")
      assertDiskOnDevice(
        deviceInfos,
        diskInfos,
        "/mnt/disk1",
        "vda@253:5",
        deviceStatAvailable = false)
      assertEquals(1, deviceInfos.get("vda").diskInfos.size)
    }
  }

  test("tmpfs, overlay and btrfs mounts get unresolved names and no df") {
    withFakeHost { host =>
      host
        .addDevice("vda", "252:0")
        .addDevice("vdb", "252:16")
        .writeMountInfo(Seq(
          rootMount,
          MountLine(30, 22, "0:52", "/mnt/disk1", "tmpfs", fsType = "tmpfs"),
          MountLine(31, 22, "0:60", "/mnt/disk2", "overlay", fsType = "overlay"),
          MountLine(32, 22, "0:99", "/mnt/disk3", "/dev/vdb", fsType = "btrfs")))
      val (deviceInfos, diskInfos) = host.discover(Seq(
        new File("/mnt/disk1/data1"),
        new File("/mnt/disk2/data1"),
        new File("/mnt/disk3/data1")))
      assertDiskOnDevice(
        deviceInfos,
        diskInfos,
        "/mnt/disk1",
        "tmpfs@0:52",
        deviceStatAvailable = false)
      assertDiskOnDevice(
        deviceInfos,
        diskInfos,
        "/mnt/disk2",
        "overlay@0:60",
        deviceStatAvailable = false)
      assertDiskOnDevice(
        deviceInfos,
        diskInfos,
        "/mnt/disk3",
        "vdb@0:99",
        deviceStatAvailable = false)
      assert(!deviceInfos.containsKey("vdb"))
    }
  }

  test("two NFS mounts with the same source name get distinct devices") {
    withFakeHost { host =>
      host
        .addDevice("vda", "252:0")
        .writeMountInfo(Seq(
          rootMount,
          MountLine(30, 22, "0:51", "/mnt/disk1", "10.0.0.1:/data", fsType = "nfs"),
          MountLine(31, 22, "0:52", "/mnt/disk2", "10.0.0.2:/data", fsType = "nfs")))
      val (deviceInfos, diskInfos) = host.discover(dirs.asScala.toSeq)
      assertEquals(2, deviceInfos.size())
      assertDiskOnDevice(
        deviceInfos,
        diskInfos,
        "/mnt/disk1",
        "data@0:51",
        deviceStatAvailable = false)
      assertDiskOnDevice(
        deviceInfos,
        diskInfos,
        "/mnt/disk2",
        "data@0:52",
        deviceStatAvailable = false)
    }
  }

  test("unresolved mounts with empty or shared names") {
    withFakeHost { host =>
      host
        .addDevice("vda", "252:0")
        .writeMountInfo(Seq(
          rootMount,
          MountLine(30, 22, "0:51", "/mnt/disk1", "/", fsType = "nfs"),
          MountLine(31, 22, "0:60", "/mnt/disk2", "10.0.0.1:/data", fsType = "nfs4"),
          MountLine(32, 22, "0:60", "/mnt/disk3", "10.0.0.1:/data", fsType = "nfs4")))
      val (deviceInfos, diskInfos) = host.discover(Seq(
        new File("/mnt/disk1/data1"),
        new File("/mnt/disk2/data1"),
        new File("/mnt/disk3/data1")))
      assertEquals(2, deviceInfos.size())
      assertDiskOnDevice(
        deviceInfos,
        diskInfos,
        "/mnt/disk1",
        "0:51",
        deviceStatAvailable = false)
      assertDiskOnDevice(
        deviceInfos,
        diskInfos,
        "/mnt/disk2",
        "data@0:60",
        deviceStatAvailable = false)
      assertDiskOnDevice(
        deviceInfos,
        diskInfos,
        "/mnt/disk3",
        "data@0:60",
        deviceStatAvailable = false)
    }
  }

  test("mount stacked on a mount point resolves to the top mount listed later") {
    withFakeHost { host =>
      host
        .addDevice("vda", "252:0")
        .addDevice("vdb", "252:16")
        .addDevice("dm-0", "253:0")
        .addDevice("dm-1", "253:1")
      val (deviceInfos, diskInfos) = host.discoverAllOrders(
        Seq(
          rootMount,
          MountLine(32, 22, "253:1", "/mnt/disk1", "/dev/mapper/vg1-lv1"),
          MountLine(31, 22, "252:16", "/mnt/disk2", "/dev/vdb"),
          MountLine(40, 32, "253:0", "/mnt/disk1", "/dev/mapper/vg0-lv0")),
        dirs.asScala.toSeq)
      assertEquals(2, deviceInfos.size())
      assertDiskOnDevice(deviceInfos, diskInfos, "/mnt/disk1", "dm-0")
      assertDiskOnDevice(deviceInfos, diskInfos, "/mnt/disk2", "vdb")
    }
  }

  test("mount attached beneath a mount point resolves to the top mount listed first") {
    withFakeHost { host =>
      host
        .addDevice("vda", "252:0")
        .addDevice("vdb", "252:16")
        .addDevice("dm-0", "253:0")
        .addDevice("dm-1", "253:1")
      val (deviceInfos, diskInfos) = host.discoverAllOrders(
        Seq(
          rootMount,
          MountLine(30, 40, "253:0", "/mnt/disk1", "/dev/mapper/vg0-lv0"),
          MountLine(31, 22, "252:16", "/mnt/disk2", "/dev/vdb"),
          MountLine(40, 22, "253:1", "/mnt/disk1", "/dev/mapper/vg1-lv1")),
        dirs.asScala.toSeq)
      assertEquals(2, deviceInfos.size())
      assertDiskOnDevice(deviceInfos, diskInfos, "/mnt/disk1", "dm-0")
      assertDiskOnDevice(deviceInfos, diskInfos, "/mnt/disk2", "vdb")
    }
  }

  test("mount on an ancestor directory hides mounts below it") {
    withFakeHost { host =>
      host
        .addDevice("vda", "252:0")
        .addDevice("vdb", "252:16")
        .addDevice("dm-0", "253:0")
        .addDevice("dm-1", "253:1")
      val (deviceInfos, diskInfos) = host.discoverAllOrders(
        Seq(
          rootMount,
          MountLine(30, 22, "253:0", "/mnt/disk1", "/dev/mapper/vg0-lv0"),
          MountLine(31, 22, "253:1", "/mnt/disk2", "/dev/mapper/vg1-lv1"),
          MountLine(41, 22, "252:16", "/mnt", "/dev/vdb")),
        dirs.asScala.toSeq)
      assertEquals(1, deviceInfos.size())
      assertEquals(1, diskInfos.size())
      assertDiskOnDevice(deviceInfos, diskInfos, "/mnt", "vdb")
      assertEquals(4, diskInfos.get("/mnt").dirs.size)
    }
  }

  test("mount point with whitespace resolves by the unescaped mountinfo path") {
    withFakeHost { host =>
      host
        .addDevice("vda", "252:0")
        .addDevice("dm-0", "253:0")
        .addDevice("dm-1", "253:1")
      val (deviceInfos, diskInfos) = host.discoverAllOrders(
        Seq(
          rootMount,
          MountLine(30, 22, "253:0", "/mnt/shuffle data", "/dev/mapper/vg0-lv0"),
          MountLine(31, 22, "253:1", "/mnt/disk2", "/dev/mapper/vg1-lv1")),
        Seq(new File("/mnt/shuffle data/data1"), new File("/mnt/disk2/data3")))
      assertEquals(2, deviceInfos.size())
      assertEquals(2, diskInfos.size())
      assertDiskOnDevice(deviceInfos, diskInfos, "/mnt/shuffle data", "dm-0")
      assertDiskOnDevice(deviceInfos, diskInfos, "/mnt/disk2", "dm-1")
    }
  }

  test("mountinfo line with an empty mount point does not drop working dirs") {
    // as a child of the root mount and as a separate tree root
    Seq(22, 99).foreach { parentId =>
      withFakeHost { host =>
        host
          .addDevice("vda", "252:0")
          .addDevice("dm-0", "253:0")
          .addDevice("dm-1", "253:1")
        val (deviceInfos, diskInfos) = host.discoverAllOrders(
          mapperMountInfo :+ MountLine(40, parentId, "253:9", "", "/dev/mapper/vg9-lv9"),
          dirs.asScala.toSeq)
        assertDmDevicesResolved(deviceInfos, diskInfos)
      }
    }
  }

  test("same device mounted twice shares one DeviceInfo; bind mount resolves its device") {
    withFakeHost { host =>
      host
        .addDevice("vda", "252:0")
        .addDevice("vdb", "252:16")
      val (deviceInfos, diskInfos) = host.discoverAllOrders(
        Seq(
          rootMount,
          MountLine(30, 22, "252:16", "/mnt/disk1", "/dev/vdb"),
          MountLine(31, 22, "252:16", "/mnt/disk2", "/dev/vdb"),
          // bind mount of a subdirectory keeps the device's major:minor
          MountLine(32, 22, "252:16", "/mnt/disk3", "/dev/vdb", root = "/var/lib/data")),
        Seq(
          new File("/mnt/disk1/data1"),
          new File("/mnt/disk2/data1"),
          new File("/mnt/disk3/data1")))
      assertEquals(1, deviceInfos.size())
      assertEquals(3, deviceInfos.get("vdb").diskInfos.size)
      assertEquals(3, diskInfos.size())
    }
  }

  test("container view: dir outside every listed mount falls back to df") {
    withFakeHost { host =>
      host
        .addDevice("vda", "252:0")
        .addDevice("dm-0", "253:0")
        // the root's parent is not listed in a container mount namespace
        .writeMountInfo(Seq(
          MountLine(30, 99, "253:0", "/mnt/disk1", "/dev/mapper/vg0-lv0")))
      val df =
        """
          |Filesystem      Size  Used Avail  Use% Mounted on
          |/dev/mapper/vg0-lv0 2000 120 1880 6% /mnt/disk1
          |/dev/dm-0           2000 120 1880 6% /mnt/disk2
          |""".stripMargin
      val (deviceInfos, diskInfos) = host.discover(
        Seq(new File("/mnt/disk1/data1"), new File("/mnt/disk2/data1")),
        df = Some(df))
      assertDiskOnDevice(deviceInfos, diskInfos, "/mnt/disk1", "dm-0")
      assertDiskOnDevice(deviceInfos, diskInfos, "/mnt/disk2", "df@/mnt/disk2", false)
    }
  }

  test("a mount stacked by canonicalization is still resolved") {
    withFakeHost { host =>
      host.addDevice("vda", "252:0")
      // a File whose first canonicalization mounts dm-0 on top of the autofs
      // mount, like an automounter triggered by path lookup
      val mountPoint = host.root.toString
      var mounted = false
      val dir = new File(host.root.toFile, "autofs-shuffle") {
        override def getCanonicalPath: String = {
          if (!mounted) {
            mounted = true
            host.addDevice("dm-0", "253:0")
            host.writeMountInfo(Seq(
              MountLine(30, 1, "0:40", mountPoint, "systemd-1", fsType = "autofs"),
              MountLine(41, 30, "253:0", mountPoint, "/dev/mapper/vg0-lv0")))
          }
          super.getCanonicalPath
        }
      }
      host.writeMountInfo(Seq(
        MountLine(30, 1, "0:40", mountPoint, "systemd-1", fsType = "autofs")))
      val (deviceInfos, diskInfos) = host.discover(Seq(dir))
      assertDiskOnDevice(
        deviceInfos,
        diskInfos,
        mountPoint,
        "dm-0")
    }
  }

  test("getCanonicalPath is called once per dir and dirs hold the canonical file") {
    withFakeHost { host =>
      host
        .addDevice("vda", "252:0")
        .addDevice("dm-0", "253:0")
      // working dir reached through a symlink resolves to the canonical path
      val realDir = Files.createDirectories(host.root.resolve("real-shuffle"))
      val link = host.root.resolve("link-shuffle")
      Files.createSymbolicLink(link, realDir)
      var canonicalizations = 0
      val countingDir = new File(link.toFile, "data") {
        override def getCanonicalPath: String = {
          canonicalizations += 1
          super.getCanonicalPath
        }
      }
      host.writeMountInfo(Seq(
        rootMount,
        MountLine(30, 22, "253:0", host.root.toString, "/dev/mapper/vg0-lv0")))
      val (_, diskInfos) = host.discover(Seq(countingDir))
      assertEquals(1, canonicalizations)
      val diskInfo = diskInfos.get(host.root.toString)
      assert(diskInfo != null, s"${host.root} not in $diskInfos")
      assertEquals(List(realDir.resolve("data").toFile), diskInfo.dirs)
    }
  }

  test("valid stat and inflight counters make the device available") {
    withFakeHost { host =>
      host
        .addDevice("vda", "252:0")
        .addDevice(
          "dm-0",
          "253:0",
          stat = Some("  1 0 0 0 1 0 0 0 0 0 0"),
          inflight = Some("       0       0"))
        .addDevice("dm-1", "253:1", stat = Some("1 0 0 0 1 0 0 0 0 0 0 0 0 0 0"))
        .addDevice(
          "dm-2",
          "253:2",
          stat = Some("1 0 0 0 1 0 0 0 0 0 0 0 0 0 0 0"))
        .writeMountInfo(Seq(
          rootMount,
          MountLine(30, 22, "253:0", "/mnt/disk1", "/dev/mapper/vg0-lv0"),
          MountLine(31, 22, "253:1", "/mnt/disk2", "/dev/mapper/vg1-lv1"),
          MountLine(32, 22, "253:2", "/mnt/disk3", "/dev/mapper/vg2-lv2")))
      val (deviceInfos, _) = host.discover(Seq(
        new File("/mnt/disk1/data1"),
        new File("/mnt/disk2/data1"),
        new File("/mnt/disk3/data1")))
      assert(deviceInfos.get("dm-0").deviceStatAvailable)
      assert(deviceInfos.get("dm-1").deviceStatAvailable)
      assert(deviceInfos.get("dm-2").deviceStatAvailable)
    }
  }

  test("dangling block symlink leaves the mount unresolved") {
    withFakeHost { host =>
      host
        .addDevice("vda", "252:0")
        .addDevice("dm-0", "253:0", dangling = true)
        .writeMountInfo(Seq(
          rootMount,
          MountLine(30, 22, "253:0", "/mnt/disk1", "/dev/mapper/vg0-lv0")))
      val (deviceInfos, diskInfos) = host.discover(Seq(new File("/mnt/disk1/data1")))
      assertDiskOnDevice(
        deviceInfos,
        diskInfos,
        "/mnt/disk1",
        "vg0-lv0@253:0",
        deviceStatAvailable = false)
    }
  }

  test("unreadable counters disable IO hang detection with one WARN per device") {
    Seq(
      ("missing stat", None, Some("0 0")),
      ("empty stat", Some(""), Some("0 0")),
      ("short stat", Some("1 0 0 0"), Some("0 0")),
      ("non-numeric stat", Some("1 0 0 0 x"), Some("0 0")),
      ("overflow", Some("9223372036854775808 0 0 0 1"), Some("0 0")),
      ("missing inflight", Some(FakeHost.VALID_STAT), None),
      ("short inflight", Some(FakeHost.VALID_STAT), Some("0"))).foreach {
      case (caseName, stat, inflight) =>
        withFakeHost { host =>
          host
            .addDevice("vda", "252:0")
            .addDevice("dm-0", "253:0", stat = stat, inflight = inflight)
            .writeMountInfo(Seq(
              rootMount,
              MountLine(30, 22, "253:0", "/mnt/disk1", "/dev/mapper/vg0-lv0")))
          var deviceInfo: DeviceInfo = null
          val appender = new LogAppender(caseName)
          withLogAppender(appender) {
            deviceInfo = host.discover(Seq(new File("/mnt/disk1/data1")))._1.get("dm-0")
          }
          assert(!deviceInfo.deviceStatAvailable, caseName)
          val warnings = appender.loggingEvents.filter(event =>
            event.getLevel == Level.WARN &&
              event.getRenderedMessage.contains("I/O counters are unavailable") &&
              event.getRenderedMessage.contains("dm-0"))
          assertEquals(1, warnings.size)
          assert(
            warnings.head.getRenderedMessage.contains(
              CelebornConf.WORKER_DISK_MONITOR_SYS_BLOCK_DIR.key),
            caseName)
        }
    }
  }

  test("one WARN per device even with two dirs, none for a healthy device") {
    withFakeHost { host =>
      host
        .addDevice("vda", "252:0")
        .addDevice("dm-0", "253:0", stat = None)
        .addDevice("dm-1", "253:1")
        .writeMountInfo(Seq(
          rootMount,
          MountLine(30, 22, "253:0", "/mnt/disk1", "/dev/mapper/vg0-lv0"),
          MountLine(31, 22, "253:0", "/mnt/disk2", "/dev/mapper/vg0-lv0"),
          MountLine(32, 22, "253:1", "/mnt/disk3", "/dev/mapper/vg1-lv1")))
      val appender = new LogAppender("counter warnings")
      var deviceInfos: java.util.Map[String, DeviceInfo] = null
      withLogAppender(appender) {
        deviceInfos = host.discover(Seq(
          new File("/mnt/disk1/data1"),
          new File("/mnt/disk2/data1"),
          new File("/mnt/disk3/data1")))._1
      }
      assert(!deviceInfos.get("dm-0").deviceStatAvailable)
      assert(deviceInfos.get("dm-1").deviceStatAvailable)
      val warnings = appender.loggingEvents.filter(event =>
        event.getLevel == Level.WARN &&
          event.getRenderedMessage.contains("I/O counters are unavailable"))
      assertEquals(1, warnings.size)
      assert(!warnings.head.getRenderedMessage.contains("dm-1"))
    }
  }

  test("dir not covered by mountinfo falls back to df, run exactly once") {
    withFakeHost { host =>
      host
        .addDevice("vda", "252:0")
        .addDevice("vdb", "252:16")
        .addDevice("dm-0", "253:0")
        // no root mount: /mnt/disk2 is not covered by mountinfo and hits df
        .writeMountInfo(Seq(
          MountLine(30, 99, "253:0", "/mnt/disk1", "/dev/mapper/vg0-lv0")))
      val df =
        """
          |Filesystem      Size  Used Avail  Use% Mounted on
          |/dev/vdb        2000 120 1880 6% /mnt/disk2
          |""".stripMargin
      val dfCalls = new AtomicInteger()
      val sysConf = host.conf
      var deviceInfos: java.util.Map[String, DeviceInfo] = null
      var diskInfos: java.util.Map[String, DiskInfo] = null
      withObjectMocked[org.apache.celeborn.common.util.Utils.type] {
        when(Utils.runCommand(dfCmd)) thenAnswer
          ((_: org.mockito.invocation.InvocationOnMock) => {
            dfCalls.incrementAndGet()
            df
          })
        val (tdeviceInfos, tdiskInfos) = DeviceInfo.getDeviceAndDiskInfos(
          Seq(new File("/mnt/disk1/data1"), new File("/mnt/disk2/data1"))
            .map(f => (f, Long.MaxValue, 1, StorageInfo.Type.HDD)),
          sysConf,
          mountInfoPath = host.mountInfoPath,
          pathCharset = UTF_8)
        deviceInfos = tdeviceInfos
        diskInfos = tdiskInfos
      }
      assertEquals(1, dfCalls.get())
      assertDiskOnDevice(deviceInfos, diskInfos, "/mnt/disk1", "dm-0")
      assertDiskOnDevice(deviceInfos, diskInfos, "/mnt/disk2", "df@/mnt/disk2", false)
    }
  }

  test("unreadable and empty mountinfo fall back to df") {
    Seq(Option.empty[Seq[MountLine]], Some(Seq.empty[MountLine])).foreach { lines =>
      withFakeHost { host =>
        host
          .addDevice("vda", "252:0")
          .addDevice("dm-0", "253:0")
          .addDevice("dm-1", "253:1")
        lines match {
          case Some(l) => host.writeMountInfo(l)
          case None =>
        }
        val (deviceInfos, diskInfos) = host.discover(dirs.asScala.toSeq, df = Some(dfMapperOut))
        assertEquals(2, deviceInfos.size())
        assertDiskOnDevice(
          deviceInfos,
          diskInfos,
          "/mnt/disk1",
          "df@/mnt/disk1",
          deviceStatAvailable = false)
        assertDiskOnDevice(
          deviceInfos,
          diskInfos,
          "/mnt/disk2",
          "df@/mnt/disk2",
          deviceStatAvailable = false)
      }
    }
  }

  test("df preserves distinct mount points with spaces instead of grouping them under root") {
    withFakeHost { host =>
      val df =
        """Filesystem 1024-blocks Used Available Capacity Mounted on
          |/dev/vda1         1000  400       600      40% /
          |/dev/dm-0         2000  120      1880       6% /mnt/shuffle data
          |malformed row /mnt/shuffle data/work
          |source with space 2000  120      1880       6% /mnt/shuffle  logs
          |""".stripMargin
      val mounts = Seq("/mnt/shuffle data", "/mnt/shuffle  logs")
      val (devices, disks) = host.discover(mounts.map(m => new File(s"$m/work")), df = Some(df))
      assertEquals(2, devices.size())
      assertEquals(2, disks.size())
      mounts.foreach { mount =>
        assertDiskOnDevice(devices, disks, mount, s"df@$mount", false)
      }
    }
  }

  test("df cannot establish device identity from prefixes, aliases or identical sources") {
    withFakeHost { host =>
      host.addDevice("dm-1", "253:1").addDevice("vda", "252:0")
      val sources = Seq("/dev/dm-10", "/dev/dm-1", "/dev/vg0/vda", "/dev/vda", "/dev/vda")
      val rows = sources.zipWithIndex.map { case (source, i) =>
        s"$source 1000 10 990 1% /mnt/disk${i + 1}"
      }
      val df = ("Filesystem Size Used Avail Use% Mounted on" +: rows).mkString("\n")
      val (devices, disks) = host.discover(dirs2.asScala.toSeq, df = Some(df))
      assertEquals(5, devices.size())
      assertEquals(5, disks.size())
      assert(devices.values().asScala.forall(d => !d.blockDeviceResolved && !d.deviceStatAvailable))
    }
  }

  test("discovery and monitoring use the configured sysfs view") {
    withFakeHost { host =>
      host
        .addDevice("vda", "252:0")
        .addDevice("dm-0", "253:0", inflight = Some("0 1"))
        .addDevice("dm-1", "253:1")
        .writeMountInfo(mapperMountInfo)
      val (deviceInfos, _) = host.discover(dirs.asScala.toSeq)
      val observedDevice = new ObservedDevice(deviceInfos.get("dm-0"), host.conf, workerSource)
      assert(!observedDevice.ioHang())
      assert(observedDevice.ioHang())
    }
  }

  test("missing configured sys block dir lists no devices") {
    withFakeHost { host =>
      host.writeMountInfo(mapperMountInfo)
      val sysConf = new CelebornConf()
      sysConf.set(
        CelebornConf.WORKER_DISK_MONITOR_SYS_BLOCK_DIR.key,
        host.root.resolve("nonexistent/sys/block").toString)
      var deviceInfos: java.util.Map[String, DeviceInfo] = null
      var diskInfos: java.util.Map[String, DiskInfo] = null
      val appender = new LogAppender("missing sys/block dir")
      withLogAppender(appender) {
        withObjectMocked[org.apache.celeborn.common.util.Utils.type] {
          when(Utils.runCommand(dfCmd)) thenReturn dfMapperOut
          val (tdeviceInfos, tdiskInfos) = DeviceInfo.getDeviceAndDiskInfos(
            dirs.asScala.toSeq.map(f => (f, Long.MaxValue, 1, StorageInfo.Type.HDD)),
            sysConf,
            mountInfoPath = host.mountInfoPath,
            pathCharset = UTF_8)
          deviceInfos = tdeviceInfos
          diskInfos = tdiskInfos
        }
      }
      assert(appender.loggingEvents.exists(event =>
        event.getRenderedMessage.contains(
          "No block devices listed") && event.getRenderedMessage.contains(
          "IO hang detection is unavailable for all disks")))
      assertEquals(2, deviceInfos.size())
      assertDiskOnDevice(
        deviceInfos,
        diskInfos,
        "/mnt/disk1",
        "vg0-lv0@253:0",
        deviceStatAvailable = false)
      assertDiskOnDevice(
        deviceInfos,
        diskInfos,
        "/mnt/disk2",
        "vg1-lv1@253:1",
        deviceStatAvailable = false)
    }
  }

  test("empty sys block dir lists no devices") {
    withFakeHost { host =>
      host.writeMountInfo(mapperMountInfo)
      var deviceInfos: java.util.Map[String, DeviceInfo] = null
      val appender = new LogAppender("empty sys/block dir")
      withLogAppender(appender) {
        deviceInfos = host.discover(dirs.asScala.toSeq)._1
      }
      assert(appender.loggingEvents.exists(event =>
        event.getRenderedMessage.contains("No block devices listed")))
      assertEquals(2, deviceInfos.size())
      assert(deviceInfos.containsKey("vg0-lv0@253:0"))
      assert(deviceInfos.containsKey("vg1-lv1@253:1"))
    }
  }

  test("mountinfo decodes mount points with the filesystem charset") {
    // The kernel writes raw path bytes; /mnt/café in ISO-8859-1 is 0xE9, which is
    // not valid UTF-8. Decoding with UTF-8 would produce a replacement character
    // and attribute the working dir to the root mount's disk instead.
    val pathCharset = Option(System.getProperty("sun.jnu.encoding"))
      .map(Charset.forName)
      .getOrElse(Charset.defaultCharset())
    assume(
      pathCharset.newEncoder().canEncode('é'),
      "getCanonicalPath re-encodes the working dir bytes with the JVM path " +
        "charset, which cannot encode é")
    withFakeHost { host =>
      host
        .addDevice("vda", "252:0")
        .addDevice("dm-0", "253:0")
        .writeMountInfo(
          Seq(
            rootMount,
            MountLine(30, 22, "253:0", "/mnt/café", "/dev/mapper/vg0-lv0")),
          StandardCharsets.ISO_8859_1)
      val (deviceInfos, diskInfos) = host.discover(
        Seq(new File("/mnt/café/shuffle")),
        charset = StandardCharsets.ISO_8859_1)
      assertEquals(1, deviceInfos.size())
      assertDiskOnDevice(deviceInfos, diskInfos, "/mnt/café", "dm-0")
      assert(!diskInfos.containsKey("/"))
    }
  }

  test("mountinfo decodes Shift_JIS mount points with a trailing backslash byte") {
    val shiftJis = Charset.forName("Shift_JIS")
    val pathCharset = Option(System.getProperty("sun.jnu.encoding"))
      .map(Charset.forName)
      .getOrElse(Charset.defaultCharset())
    assume(
      pathCharset == shiftJis || pathCharset.newEncoder().canEncode('表'),
      "the JVM path charset cannot encode the test mount point")
    withFakeHost { host =>
      host
        .addDevice("vda", "252:0")
        .addDevice("dm-0", "253:0")
        .writeMountInfo(
          Seq(
            rootMount,
            MountLine(30, 22, "253:0", "/mnt/表", "/dev/mapper/vg0-lv0")),
          shiftJis)
      val (deviceInfos, diskInfos) =
        host.discover(Seq(new File("/mnt/表/shuffle")), charset = shiftJis)
      assertEquals(1, deviceInfos.size())
      assertDiskOnDevice(deviceInfos, diskInfos, "/mnt/表", "dm-0")
    }
  }

  test("ioHang follows outstanding reads and writes through the counters") {
    withFakeHost { host =>
      host
        .addDevice("vda", "252:0")
        .addDevice(
          "dm-0",
          "253:0",
          stat = Some("100 0 0 0 200 0 0 0 0 0 0"),
          inflight = Some("1 0"))
        .writeMountInfo(Seq(
          rootMount,
          MountLine(30, 22, "253:0", "/mnt/disk1", "/dev/mapper/vg0-lv0")))
      val (deviceInfos, _) = host.discover(Seq(new File("/mnt/disk1/data1")))
      val device = new ObservedDevice(deviceInfos.get("dm-0"), host.conf, workerSource)
      val statFile = host.devicesDir.resolve("dm-0").resolve("stat")
      val inflightFile = host.devicesDir.resolve("dm-0").resolve("inflight")

      // first sample just primes the counters
      assert(!device.ioHang())
      // unchanged reads with an outstanding read -> hang
      assert(device.ioHang())
      // reads advance again -> not hung
      Files.write(statFile, "200 0 0 0 200 0 0 0 0 0 0".getBytes(StandardCharsets.US_ASCII))
      assert(!device.ioHang())
      // frozen once more -> hung
      assert(device.ioHang())

      // write hang: writes frozen with an outstanding write; the first sample
      // only primes the write inflight counter, the second detects the hang
      Files.write(inflightFile, "0 1".getBytes(StandardCharsets.US_ASCII))
      assert(!device.ioHang())
      assert(device.ioHang())
      // inflight decreasing is progress
      Files.write(inflightFile, "0 0".getBytes(StandardCharsets.US_ASCII))
      assert(!device.ioHang())
    }
  }

  test("ioHang ignores readable counters under an unresolved device's synthetic name") {
    withFakeHost { host =>
      host
        .addDevice("vda", "252:0")
        .addDevice("dm-0", "253:0", dangling = true)
        .writeMountInfo(Seq(
          rootMount,
          MountLine(30, 22, "253:0", "/mnt/disk1", "/dev/mapper/vg0-lv0")))
      val (deviceInfos, _) = host.discover(Seq(new File("/mnt/disk1/data1")))
      val info = deviceInfos.get("vg0-lv0@253:0")
      // These counters would signal a hang on the second sample if trusted.
      host.addDevice(info.name, "253:1", inflight = Some("1 0"))
      val device = new ObservedDevice(info, host.conf, workerSource)
      assert(!device.ioHang())
      assert(!info.deviceStatAvailable)
      assert(!device.ioHang())
      assert(!info.deviceStatAvailable)
    }
  }

  test("verified counters retry without repeated warnings and reset the baseline after a gap") {
    withFakeHost { host =>
      host.addDevice("dm-0", "253:0", inflight = None).writeMountInfo(mapperMountInfo)
      val sysConf = host.conf
      sysConf.set(CelebornConf.WORKER_DISK_MONITOR_CHECKLIST.key, "iohang")
      val appender = new LogAppender("counter recovery")
      withLogAppender(appender) {
        val (devices, disks) = host.discover(Seq(new File("/mnt/disk1/data")))
        val monitor = new LocalDeviceMonitor(
          sysConf,
          mock[DeviceObserver],
          devices,
          disks,
          new WorkerSource(sysConf))
        monitor.init()
        val info = devices.get("dm-0")
        val device = monitor.observedDevices.get(info)
        assert(!info.deviceStatAvailable)
        assert(!device.ioHang())
        assert(!device.ioHang())
        val warnings = appender.loggingEvents.filter(event =>
          event.getLevel == Level.WARN && event.getRenderedMessage.contains("dm-0"))
        assertEquals(1, warnings.size)
        val inflight = host.devicesDir.resolve("dm-0").resolve("inflight")
        Files.write(inflight, "1 0".getBytes(UTF_8))
        assert(!device.ioHang())
        assert(info.deviceStatAvailable)
        assert(device.ioHang())
        Files.write(inflight, "1 invalid".getBytes(UTF_8))
        assert(!device.ioHang())
        assert(!info.deviceStatAvailable)
        Files.write(inflight, "1 0".getBytes(UTF_8))
        assert(!device.ioHang())
        assert(device.ioHang())
      }
    }
  }

  test("one IO_HANG sample notifies both mounts of the stalled device only") {
    withFakeHost { host =>
      host
        .addDevice("vda", "252:1")
        .addDevice("dm-0", "253:0", inflight = Some("1 0"))
        .writeMountInfo(Seq(
          rootMount,
          MountLine(30, 22, "253:0", "/mnt/disk1", "/dev/mapper/vg0-lv0"),
          MountLine(31, 22, "253:0", "/mnt/disk2", "/dev/mapper/vg0-lv0")))
      val (deviceInfos, diskInfos) = host.discover(dirs.asScala.toSeq :+ new File("/other"))
      val sysConf = host.conf
      sysConf.set(CelebornConf.WORKER_DISK_MONITOR_CHECKLIST.key, "iohang")
      val observer = mock[DeviceObserver]
      val monitor =
        new LocalDeviceMonitor(sysConf, observer, deviceInfos, diskInfos, new WorkerSource(sysConf))
      monitor.init()
      assertEquals(2, monitor.observedDevices.size())
      val device = monitor.observedDevices.get(deviceInfos.get("dm-0"))
      monitor.diskCheck.run()
      assert(device.nonCriticalErrors.isEmpty)
      monitor.diskCheck.run()
      assertEquals(1, device.nonCriticalErrors.get(DiskStatus.IO_HANG).size())
      verify(observer).notifyNonCriticalError("/mnt/disk1", DiskStatus.IO_HANG)
      verify(observer).notifyNonCriticalError("/mnt/disk2", DiskStatus.IO_HANG)
      verify(observer, never).notifyNonCriticalError("/", DiskStatus.IO_HANG)
      assertEquals(DiskStatus.HEALTHY, diskInfos.get("/").status)
      assertEquals(
        DiskStatus.IO_HANG,
        diskInfos.get("/mnt/disk1").status)
      assertEquals(DiskStatus.IO_HANG, diskInfos.get("/mnt/disk2").status)
    }
  }

  test("unresolved mount never shares an ObservedDevice with a real device") {
    withFakeHost { host =>
      host
        .addDevice("vda", "252:0")
        .addDevice("vdb", "252:16")
        .writeMountInfo(Seq(
          rootMount,
          MountLine(30, 22, "252:16", "/mnt/disk1", "/dev/vdb"),
          MountLine(31, 22, "0:99", "/mnt/disk2", "/dev/vdb", fsType = "btrfs")))
      val (deviceInfos, diskInfos) = host.discover(Seq(
        new File("/mnt/disk1/data1"),
        new File("/mnt/disk2/data3")))
      assertEquals(2, deviceInfos.size())
      val monitor =
        new LocalDeviceMonitor(
          host.conf,
          mock[DeviceObserver],
          deviceInfos,
          diskInfos,
          workerSource)
      monitor.init()
      assertEquals(2, monitor.observedDevices.size())
      assert(monitor.observedDevices.containsKey(new DeviceInfo("vdb")))
      assert(monitor.observedDevices.containsKey(new DeviceInfo("vdb@0:99")))
    }
  }

  test("synthetic device error gauges remain distinct after Prometheus normalization") {
    withFakeHost { host =>
      val mounts = Seq("/mnt/disk-1", "/mnt/disk_1")
      val df =
        """Filesystem 1024-blocks Used Available Capacity Mounted on
          |/dev/vda 1000 10 990 1% /mnt/disk-1
          |/dev/vdb 1000 10 990 1% /mnt/disk_1
          |""".stripMargin
      val (devices, _) = host.discover(mounts.map(m => new File(s"$m/work")), df = Some(df))
      val source = new WorkerSource(host.conf)
      mounts.foreach { mount =>
        val device = new ObservedDevice(devices.get(s"df@$mount"), host.conf, source)
        device.notifyObserversOnNonCriticalError(List(mount), DiskStatus.READ_OR_WRITE_FAILURE)
      }
      val gauges = source.gauges().filter(_.name == "Device_ReadOrWriteFailure_Count")
      assertEquals(2, gauges.size)
      val samples = gauges.map(source.getGaugeMetrics)
      mounts.foreach { mount =>
        assertEquals(1, samples.count(_.contains(s"""device="df@$mount"""")))
      }
    }
  }

  test("escaped label values render one line per sample and unescape to the original") {
    val mountPoint = "/mnt/shuffle 100%\"q\"\\x\ny"
    withFakeHost { host =>
      host
        .addDevice("vda", "252:0")
        .addDevice("dm-0", "253:0")
        .writeMountInfo(Seq(
          rootMount,
          MountLine(30, 22, "253:0", mountPoint, "/dev/mapper/vg0-lv0")))
      val (deviceInfos, diskInfos) = host.discover(Seq(new File(mountPoint + "/data1")))
      val conf = host.conf
      conf.set(WORKER_DISK_MONITOR_CHECK_INTERVAL.key, "3600s")
      val source = new WorkerSource(conf)
      new LocalDeviceMonitor(conf, mock[DeviceObserver], deviceInfos, diskInfos, source).init()

      val rendered = source.gauges()
        .filter(_.name == WorkerSource.DISK_STATUS)
        .map(source.getGaugeMetrics)
      assertEquals(1, rendered.size)
      val lines = rendered.head.split("\n").filter(_.nonEmpty)
      // HELP, TYPE and exactly one sample line despite the LF in the value
      assertEquals(3, lines.length)
      val sample = lines(2)
      // collect the label value; '\"' and '\\' are escapes, a bare '"' ends it
      val valueStart = sample.indexOf("mountpoint=\"") + "mountpoint=\"".length
      val labelValue = {
        val out = new StringBuilder
        var i = valueStart
        while (i < sample.length && sample(i) != '"') {
          if (sample(i) == '\\' && i + 1 < sample.length) {
            out.append(sample(i)).append(sample(i + 1))
            i += 2
          } else {
            out.append(sample(i))
            i += 1
          }
        }
        out.toString
      }
      def unescape(s: String): String = {
        val out = new StringBuilder
        var i = 0
        while (i < s.length) {
          if (s(i) == '\\' && i + 1 < s.length) {
            s(i + 1) match {
              case 'n' => out.append('\n')
              case '\\' => out.append('\\')
              case '"' => out.append('"')
              case c => out.append('\\').append(c)
            }
            i += 2
          } else {
            out.append(s(i))
            i += 1
          }
        }
        out.toString
      }
      assertEquals(mountPoint, unescape(labelValue))

      val deviceGauge = source.gauges()
        .find(g =>
          g.name == WorkerSource.DEVICE_OS_TOTAL_CAPACITY &&
            g.labels.get("device").contains("dm-0"))
      assert(deviceGauge.isDefined)
      assert(source.getGaugeMetrics(deviceGauge.get).contains("""device="dm-0""""))
    }
  }

  test("cleaner and flusher thread names keep a '%' mount point literal") {
    withFakeHost { host =>
      host
        .addDevice("vda", "252:0")
        .addDevice("dm-0", "253:0")
      val mountPoint = new File(host.root.toFile, "shuffle 100%").getCanonicalPath
      val conf = host.conf
      conf.set(CelebornConf.WORKER_STORAGE_DIRS.key, host.root.toString)
      val deviceInfo = new DeviceInfo("dm-0")
      val diskInfo =
        new DiskInfo(mountPoint, List(new File(mountPoint, "shuffle-working")), deviceInfo, conf)
      deviceInfo.addDiskInfo(diskInfo)
      val deviceInfos = new java.util.HashMap[String, DeviceInfo]()
      deviceInfos.put("dm-0", deviceInfo)
      val diskInfos = new java.util.HashMap[String, DiskInfo]()
      diskInfos.put(mountPoint, diskInfo)
      val threadPoolSource = ThreadPoolSource(new CelebornConf(), "worker")
      withObjectMocked[org.apache.celeborn.common.meta.DeviceInfo.type] {
        when(DeviceInfo.getDeviceAndDiskInfos(
          org.mockito.ArgumentMatchers.any[Seq[(File, Long, Int, StorageInfo.Type)]],
          org.mockito.ArgumentMatchers.any[CelebornConf])) thenReturn
          ((deviceInfos, diskInfos))
        val storageManager = new StorageManager(conf, new WorkerSource(conf))
        try {
          def threadNames: Set[String] =
            Thread.getAllStackTraces.keySet().asScala.map(_.getName).toSet

          assert(
            threadNames.exists(name =>
              name.startsWith(s"LocalFlusher@") && name.endsWith(s"-$mountPoint-0")),
            s"no flusher thread for $mountPoint in $threadNames")

          // the cleaner pool only spawns threads on demand; submit a task
          val diskOperatorsField =
            classOf[StorageManager].getDeclaredField("diskOperators")
          diskOperatorsField.setAccessible(true)
          val diskOperators = diskOperatorsField.get(storageManager)
            .asInstanceOf[java.util.concurrent.ConcurrentHashMap[
              String,
              java.util.concurrent.ThreadPoolExecutor]]
          val cleanerPool = s"worker-disk-$mountPoint-cleaner"
          val cleanerLabel = Map("threadPool" -> cleanerPool)
          diskOperators.get(mountPoint).submit(new Runnable {
            def run(): Unit = {}
          }).get()
          assert(
            threadNames.exists(_.startsWith(cleanerPool)),
            s"no cleaner thread like $cleanerPool in $threadNames")

          storageManager.notifyError(mountPoint, DiskStatus.CRITICAL_ERROR)
          assert(!threadPoolSource.gaugeExists("pool_size", cleanerLabel))
          assert(!diskOperators.containsKey(mountPoint))

          storageManager.notifyHealthy(mountPoint)
          assert(diskOperators.containsKey(mountPoint))
          val threadName = new java.util.concurrent.atomic.AtomicReference[String]()
          diskOperators.get(mountPoint).submit(new Runnable {
            def run(): Unit = threadName.set(Thread.currentThread().getName)
          }).get()
          assert(
            threadName.get != null && threadName.get.startsWith(s"$cleanerPool-"),
            s"cleaner task ran on ${threadName.get}, expected $cleanerPool-*")
          assert(threadPoolSource.gaugeExists("pool_size", cleanerLabel))
        } finally {
          storageManager.close(CelebornExitKind.EXIT_IMMEDIATELY)
        }
      }
    }
  }
}

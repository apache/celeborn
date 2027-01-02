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

package org.apache.celeborn.service.deploy.master.quota

import java.io.File
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.util
import java.util.concurrent.{CountDownLatch, TimeUnit}

import scala.collection.JavaConverters.{mapAsJavaMapConverter, mapAsScalaMapConverter, seqAsJavaListConverter}
import scala.util.Random

import org.junit.Assert.{assertEquals, assertFalse, assertTrue}
import org.scalatest.{BeforeAndAfterAll, BeforeAndAfterEach}

import org.apache.celeborn.CelebornFunSuite
import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.identity.UserIdentifier
import org.apache.celeborn.common.internal.Logging
import org.apache.celeborn.common.meta.WorkerInfo
import org.apache.celeborn.common.metrics.source.{ResourceConsumptionSource, Role}
import org.apache.celeborn.common.protocol.message.ControlMessages.CheckQuotaResponse
import org.apache.celeborn.common.quota.{ResourceConsumption, StorageQuota}
import org.apache.celeborn.common.rpc.RpcEnv
import org.apache.celeborn.common.util.{JavaUtils, Utils}
import org.apache.celeborn.server.common.service.config.{ConfigService, DynamicConfigServiceFactory, FsConfigServiceImpl}
import org.apache.celeborn.service.deploy.master.MasterSource
import org.apache.celeborn.service.deploy.master.clustermeta.{AbstractMetaManager, SingleMasterMetaManager}

class QuotaManagerSuite extends CelebornFunSuite
  with BeforeAndAfterAll
  with BeforeAndAfterEach
  with Logging {
  protected var quotaManager: QuotaManager = _

  private var resourceConsumptionSource: ResourceConsumptionSource = _

  val worker = new WorkerInfo(
    "localhost",
    10001,
    10002,
    10003,
    10004)

  var statusSystem: AbstractMetaManager = _

  var rpcEnv: RpcEnv = _

  val workerToResourceConsumptions =
    JavaUtils.newConcurrentHashMap[String, util.Map[UserIdentifier, ResourceConsumption]]()

  val conf = new CelebornConf()

  var configService: ConfigService = _

  val metricsInstanceLabel = s"""instance="${Utils.localHostName(conf)}:${conf.masterHttpPort}""""

  private val extraInfo = Map(CelebornConf.QUOTA_INTERRUPT_SHUFFLE_ENABLED.key -> "true").asJava

  override def beforeAll(): Unit = {
    conf.set(CelebornConf.DYNAMIC_CONFIG_STORE_BACKEND, "FS")
    conf.set(
      CelebornConf.DYNAMIC_CONFIG_STORE_FS_PATH.key,
      getTestResourceFile("dynamicConfig-quota.yaml").getPath)
    conf.set("celeborn.master.userResourceConsumption.metrics.enabled", "true")
    resourceConsumptionSource = new ResourceConsumptionSource(conf, Role.MASTER)
    DynamicConfigServiceFactory.reset()
    configService = DynamicConfigServiceFactory.getConfigService(conf)

    rpcEnv = RpcEnv.create(
      "test-rpc",
      "rpc",
      "localhost",
      9001,
      conf,
      "master",
      None)
    statusSystem = new SingleMasterMetaManager(rpcEnv, conf)
    statusSystem.workersMap.put(worker.toUniqueId, worker)
    quotaManager = new QuotaManager(
      statusSystem,
      new MasterSource(conf),
      resourceConsumptionSource,
      conf,
      configService)
  }

  override def afterAll(): Unit = {
    rpcEnv.shutdown()
  }

  test("test celeborn quota conf") {
    configService.refreshCache()
    assertEquals(
      quotaManager.getUserStorageQuota(UserIdentifier("tenant_01", "Jerry")),
      StorageQuota(
        Utils.byteStringAsBytes("100G"),
        10000,
        Utils.byteStringAsBytes("10G"),
        Long.MaxValue))
    // Fallback to tenant level
    assertEquals(
      quotaManager.getUserStorageQuota(UserIdentifier("tenant_01", "name_not_exist")),
      StorageQuota(
        Utils.byteStringAsBytes("10G"),
        1000,
        Utils.byteStringAsBytes("10G"),
        Long.MaxValue))
    // Fallback to system level
    assertEquals(
      quotaManager.getUserStorageQuota(UserIdentifier("tenant_not_exist", "Tom")),
      StorageQuota(
        Utils.byteStringAsBytes("1G"),
        100,
        Utils.byteStringAsBytes("1G"),
        Long.MaxValue))
  }

  test("test check user quota return result") {
    val user = UserIdentifier("tenant_01", "Jerry")
    val rc1 =
      ResourceConsumption(Utils.byteStringAsBytes("10G"), 20, Utils.byteStringAsBytes("1G"), 40)
    val rc2 =
      ResourceConsumption(Utils.byteStringAsBytes("10G"), 20, Utils.byteStringAsBytes("30G"), 40)
    val rc3 =
      ResourceConsumption(
        Utils.byteStringAsBytes("200G"),
        20000,
        Utils.byteStringAsBytes("30G"),
        40)

    addUserConsumption(user, rc1)
    quotaManager.updateResourceConsumption()
    val res1 = checkUserQuota(user)

    addUserConsumption(user, rc2)
    quotaManager.updateResourceConsumption()
    val res2 = checkUserQuota(user)

    addUserConsumption(user, rc3)
    quotaManager.updateResourceConsumption()
    val res3 = checkUserQuota(user)

    val exp1 = CheckQuotaResponse(true, "")
    val exp2 = CheckQuotaResponse(
      false,
      s"User storage usage reach threshold. " +
        s"User: `tenant_01`.`Jerry`.  " +
        s"HDFS_BYTES_WRITTEN(30.0 GiB) exceeds quota(10.0 GiB). ")
    val exp3 = CheckQuotaResponse(
      false,
      s"User storage usage reach threshold. " +
        s"User: `tenant_01`.`Jerry`.  " +
        s"DISK_BYTES_WRITTEN(200.0 GiB) exceeds quota(100.0 GiB). " +
        s"DISK_FILE_COUNT(20000) exceeds quota(10000). " +
        s"HDFS_BYTES_WRITTEN(30.0 GiB) exceeds quota(10.0 GiB). ")

    assert(res1 == exp1)
    assert(res2 == exp2)
    assert(res3 == exp3)
    clearUserConsumption()
  }

  test("test check application quota return result") {
    val user = UserIdentifier("tenant_01", "Jerry")
    var rc =
      ResourceConsumption(
        Utils.byteStringAsBytes("200G"),
        20000,
        Utils.byteStringAsBytes("30G"),
        40)
    rc.withSubResourceConsumptions(
      Map(
        "app1" -> ResourceConsumption(
          Utils.byteStringAsBytes("150G"),
          15000,
          Utils.byteStringAsBytes("25G"),
          20),
        "app2" -> ResourceConsumption(
          Utils.byteStringAsBytes("50G"),
          5000,
          Utils.byteStringAsBytes("5G"),
          20)).asJava)

    statusSystem.updateApplicationInfo("app1", user, extraInfo)
    statusSystem.updateApplicationInfo("app2", user, extraInfo)
    addUserConsumption(user, rc)
    conf.set("celeborn.quota.cluster.diskBytesWritten", "60gb")
    configService.refreshCache()
    quotaManager.updateResourceConsumption()
    var res1 = checkUserQuota(user)
    var res2 = checkApplicationQuota("app1")
    var res3 = checkApplicationQuota("app2")

    val succeed = CheckQuotaResponse(true, "")
    val failed = CheckQuotaResponse(
      false,
      s"User storage usage reach threshold. " +
        s"User: `tenant_01`.`Jerry`.  " +
        s"DISK_BYTES_WRITTEN(200.0 GiB) exceeds quota(100.0 GiB). " +
        s"DISK_FILE_COUNT(20000) exceeds quota(10000). " +
        s"HDFS_BYTES_WRITTEN(30.0 GiB) exceeds quota(10.0 GiB). ")
    assert(res1 == failed)
    assert(res2 == CheckQuotaResponse(
      false,
      "User storage usage reach threshold. " +
        "User: `tenant_01`.`Jerry`.  Used: " +
        "ResourceConsumption(" +
        "diskBytesWritten: 150.0 GiB, " +
        "diskFileCount: 15000, " +
        "hdfsBytesWritten: 25.0 GiB, " +
        "hdfsFileCount: 20, " +
        "s3BytesWritten: 0.0 B, " +
        "s3FileCount: 0, " +
        "ossBytesWritten: 0.0 B, " +
        "ossFileCount: 0), " +
        "Threshold: " +
        "Quota[" +
        "diskBytesWritten=100.0 GiB, " +
        "diskFileCount=10000, " +
        "hdfsBytesWritten=10.0 GiB, " +
        "hdfsFileCount=9223372036854775807]"))
    assert(res3 == succeed)

    conf.set("celeborn.quota.cluster.diskBytesWritten", "50gb")
    configService.refreshCache()
    quotaManager.updateResourceConsumption()
    res1 = checkUserQuota(user)
    res2 = checkApplicationQuota("app1")
    res3 = checkApplicationQuota("app2")

    assert(res1 == failed)
    assert(res2 == CheckQuotaResponse(
      false,
      "User storage usage reach threshold. User: `tenant_01`.`Jerry`.  " +
        "Used: ResourceConsumption(" +
        "diskBytesWritten: 150.0 GiB, " +
        "diskFileCount: 15000, " +
        "hdfsBytesWritten: 25.0 GiB, " +
        "hdfsFileCount: 20, " +
        "s3BytesWritten: 0.0 B, " +
        "s3FileCount: 0, " +
        "ossBytesWritten: 0.0 B, " +
        "ossFileCount: 0), " +
        "Threshold: Quota[" +
        "diskBytesWritten=100.0 GiB, " +
        "diskFileCount=10000, " +
        "hdfsBytesWritten=10.0 GiB, " +
        "hdfsFileCount=9223372036854775807]"))
    assert(res3 == CheckQuotaResponse(
      false,
      "Cluster storage usage reach threshold. " +
        "Used: ResourceConsumption(" +
        "diskBytesWritten: 50.0 GiB, " +
        "diskFileCount: 5000, " +
        "hdfsBytesWritten: 5.0 GiB, " +
        "hdfsFileCount: 20, " +
        "s3BytesWritten: 0.0 B, " +
        "s3FileCount: 0, " +
        "ossBytesWritten: 0.0 B, " +
        "ossFileCount: 0), " +
        "Threshold: " +
        "Quota[" +
        "diskBytesWritten=50.0 GiB, " +
        "diskFileCount=9223372036854775807, " +
        "hdfsBytesWritten=8.0 EiB, " +
        "hdfsFileCount=9223372036854775807]"))
    clearUserConsumption()

    rc =
      ResourceConsumption(
        Utils.byteStringAsBytes("50G"),
        1000,
        Utils.byteStringAsBytes("5G"),
        40)
    rc.withSubResourceConsumptions(
      Map(
        "app1" -> ResourceConsumption(
          Utils.byteStringAsBytes("40G"),
          500,
          Utils.byteStringAsBytes("3G"),
          20),
        "app2" -> ResourceConsumption(
          Utils.byteStringAsBytes("10G"),
          500,
          Utils.byteStringAsBytes("2G"),
          20)).asJava)

    statusSystem.updateApplicationInfo("app1", user, extraInfo)
    statusSystem.updateApplicationInfo("app2", user, extraInfo)
    addUserConsumption(user, rc)
    conf.set("celeborn.quota.cluster.diskBytesWritten", "20gb")
    configService.refreshCache()
    quotaManager.updateResourceConsumption()

    res1 = checkUserQuota(user)
    res2 = checkApplicationQuota("app1")
    res3 = checkApplicationQuota("app2")

    assert(res1 == CheckQuotaResponse(
      false,
      "Cluster storage usage reach threshold. " +
        "DISK_BYTES_WRITTEN(50.0 GiB) exceeds quota(20.0 GiB). "))
    assert(res2 == CheckQuotaResponse(
      false,
      "Cluster storage usage reach threshold. " +
        "Used: " +
        "ResourceConsumption(" +
        "diskBytesWritten: 40.0 GiB, " +
        "diskFileCount: 500, " +
        "hdfsBytesWritten: 3.0 GiB, " +
        "hdfsFileCount: 20, " +
        "s3BytesWritten: 0.0 B, " +
        "s3FileCount: 0, " +
        "ossBytesWritten: 0.0 B, " +
        "ossFileCount: 0), " +
        "Threshold: " +
        "Quota[diskBytesWritten=20.0 GiB, " +
        "diskFileCount=9223372036854775807, " +
        "hdfsBytesWritten=8.0 EiB, " +
        "hdfsFileCount=9223372036854775807]"))
    assert(res3 == CheckQuotaResponse(true, ""))

    clearUserConsumption()
  }

  test("test handleResourceConsumption time - case1") {
    // 1000 users 100w applications, all exceeded
    conf.set("celeborn.quota.tenant.diskBytesWritten", "1mb")
    conf.set("celeborn.quota.cluster.diskBytesWritten", "1mb")
    configService.refreshCache()
    val MAX = 2L * 1024 * 1024 * 1024
    val MIN = 1L * 1024 * 1024 * 1024
    val random = new Random()
    for (i <- 0 until 1000) {
      val user = UserIdentifier("default", s"user$i")
      val subResourceConsumption = (0 until 1000).map {
        index =>
          val appId = s"$user$i app$index"
          val consumption = ResourceConsumption(
            MIN + Math.abs(random.nextLong()) % (MAX - MIN),
            MIN + Math.abs(random.nextLong()) % (MAX - MIN),
            MIN + Math.abs(random.nextLong()) % (MAX - MIN),
            MIN + Math.abs(random.nextLong()) % (MAX - MIN))
          statusSystem.updateApplicationInfo(appId, user, extraInfo)
          (appId, consumption)
      }.toMap
      val userConsumption = subResourceConsumption.values.foldRight(
        ResourceConsumption(0, 0, 0, 0))(_ add _)
      userConsumption.subResourceConsumptions = subResourceConsumption.asJava
      addUserConsumption(user, userConsumption)
    }

    quotaManager.updateResourceConsumption()

    val res = resourceConsumptionSource.getMetrics
    for (i <- 0 until 1000) {
      val user = UserIdentifier("default", s"user$i")
      assert(res.contains(
        s"""metrics_diskFileCount_Value{$metricsInstanceLabel,name="user$i",role="Master",tenantId="default"}"""))
      assert(res.contains(
        s"""metrics_diskFileCount_Value{$metricsInstanceLabel,name="user$i",role="Master",tenantId="default"}"""))
      assert(res.contains(
        s"""metrics_hdfsFileCount_Value{$metricsInstanceLabel,name="user$i",role="Master",tenantId="default"}"""))
      assert(res.contains(
        s"""metrics_hdfsBytesWritten_Value{$metricsInstanceLabel,name="user$i",role="Master",tenantId="default"}"""))
      assertFalse(quotaManager.checkUserQuotaStatus(user).isAvailable)
      (0 until 1000).foreach {
        index =>
          val appId = s"$user$i app$index"
          assertFalse(quotaManager.checkApplicationQuotaStatus(appId).isAvailable)
      }
    }
    clearUserConsumption()
  }

  test("test handleResourceConsumption time - case2") {
    // 1000 users 2000000 applications, all exceeded
    conf.set("celeborn.quota.tenant.diskBytesWritten", "1mb")
    conf.set("celeborn.quota.cluster.diskBytesWritten", "1mb")
    configService.refreshCache()
    val MAX = 2L * 1024 * 1024 * 1024
    val MIN = 1L * 1024 * 1024 * 1024
    val random = new Random()
    for (i <- 0 until 1000) {
      val user = UserIdentifier("default", s"user$i")
      val subResourceConsumption =
        if (i < 100) {
          (0 until 1000).map {
            index =>
              val appId = s"$user$i case2_app$index"
              val consumption = ResourceConsumption(
                MIN + Math.abs(random.nextLong()) % (MAX - MIN),
                MIN + Math.abs(random.nextLong()) % (MAX - MIN),
                MIN + Math.abs(random.nextLong()) % (MAX - MIN),
                MIN + Math.abs(random.nextLong()) % (MAX - MIN))
              statusSystem.updateApplicationInfo(appId, user, extraInfo)
              (appId, consumption)
          }.toMap
        } else {
          (0 until 1000).map {
            index =>
              val appId = s"$user$i case2_app$index"
              val consumption = ResourceConsumption(0, 0, 0, 0)
              statusSystem.updateApplicationInfo(appId, user, extraInfo)
              (appId, consumption)
          }.toMap
        }
      val userConsumption = subResourceConsumption.values.foldRight(
        ResourceConsumption(0, 0, 0, 0))(_ add _)
      userConsumption.subResourceConsumptions = subResourceConsumption.asJava
      addUserConsumption(user, userConsumption)
    }

    quotaManager.updateResourceConsumption()

    val res = resourceConsumptionSource.getMetrics
    for (i <- 0 until 1000) {
      val user = UserIdentifier("default", s"user$i")
      assert(res.contains(
        s"""metrics_diskFileCount_Value{$metricsInstanceLabel,name="user$i",role="Master",tenantId="default"}"""))
      assert(res.contains(
        s"""metrics_diskFileCount_Value{$metricsInstanceLabel,name="user$i",role="Master",tenantId="default"}"""))
      assert(res.contains(
        s"""metrics_hdfsFileCount_Value{$metricsInstanceLabel,name="user$i",role="Master",tenantId="default"}"""))
      assert(res.contains(
        s"""metrics_hdfsBytesWritten_Value{$metricsInstanceLabel,name="user$i",role="Master",tenantId="default"}"""))
      assertFalse(quotaManager.checkUserQuotaStatus(user).isAvailable)
      (0 until 1000).foreach {
        index =>
          val appId = s"$user$i case2_app$index"
          if (i < 100) {
            assertFalse(quotaManager.checkApplicationQuotaStatus(appId).isAvailable)
          } else {
            assertTrue(quotaManager.checkApplicationQuotaStatus(appId).isAvailable)
          }
      }
    }
    clearUserConsumption()
  }

  test("test user resource consumption metrics include S3 and OSS") {
    val user = UserIdentifier("tenant_s3", "s3User")
    val appConsumption = ResourceConsumption(
      100,
      1,
      200,
      2,
      s3BytesWritten = 3000,
      s3FileCount = 3,
      ossBytesWritten = 4000,
      ossFileCount = 4)
    val userConsumption = ResourceConsumption(
      100,
      1,
      200,
      2,
      Map("s3App" -> appConsumption).asJava,
      s3BytesWritten = 3000,
      s3FileCount = 3,
      ossBytesWritten = 4000,
      ossFileCount = 4)
    val diskUser = UserIdentifier("tenant_s3", "diskUser")
    statusSystem.updateApplicationInfo("s3App", user, extraInfo)
    statusSystem.updateApplicationInfo("diskApp", diskUser, extraInfo)
    addUserConsumption(user, userConsumption)
    addUserConsumption(
      diskUser,
      ResourceConsumption(
        100,
        1,
        200,
        2,
        Map("diskApp" -> ResourceConsumption(100, 1, 200, 2)).asJava))

    try {
      quotaManager.updateResourceConsumption()

      val res = resourceConsumptionSource.getMetrics
      val labels = s"""$metricsInstanceLabel,name="s3User",role="Master",tenantId="tenant_s3""""
      assert(res.contains(s"""metrics_s3FileCount_Value{$labels} 3"""))
      assert(res.contains(s"""metrics_s3BytesWritten_Value{$labels} 3000"""))
      assert(res.contains(s"""metrics_ossFileCount_Value{$labels} 4"""))
      assert(res.contains(s"""metrics_ossBytesWritten_Value{$labels} 4000"""))

      // A user without S3/OSS usage gets no S3/OSS gauges.
      val diskLabels =
        s"""$metricsInstanceLabel,name="diskUser",role="Master",tenantId="tenant_s3""""
      assert(res.contains(s"""metrics_diskFileCount_Value{$diskLabels} 1"""))
      assert(!res.contains(s"""metrics_s3FileCount_Value{$diskLabels}"""))
      assert(!res.contains(s"""metrics_ossFileCount_Value{$diskLabels}"""))
    } finally {
      clearUserConsumption()
    }
  }

  test("test user level conf") {
    val conf1 = new CelebornConf()
    conf1.set(CelebornConf.DYNAMIC_CONFIG_STORE_BACKEND, "FS")
    conf1.set(
      CelebornConf.DYNAMIC_CONFIG_STORE_FS_PATH.key,
      getTestResourceFile("dynamicConfig-quota-2.yaml").getPath)
    val rpcEnv = RpcEnv.create(
      "test-rpc",
      "rpc",
      "localhost",
      9002,
      conf,
      "master",
      None)
    val statusSystem1 = new SingleMasterMetaManager(rpcEnv, conf)
    statusSystem1.workersMap.put(worker.toUniqueId, worker)
    val quotaManager1 = new QuotaManager(
      statusSystem1,
      new MasterSource(conf1),
      resourceConsumptionSource,
      conf1,
      new FsConfigServiceImpl(conf1))

    val user = UserIdentifier("tenant_01", "Jerry")
    val user1 = UserIdentifier("tenant_01", "John")

    val rc =
      ResourceConsumption(
        Utils.byteStringAsBytes("200G"),
        20000,
        Utils.byteStringAsBytes("30G"),
        40)
    rc.withSubResourceConsumptions(
      Map(
        "app1" -> ResourceConsumption(
          Utils.byteStringAsBytes("150G"),
          15000,
          Utils.byteStringAsBytes("25G"),
          20),
        "app2" -> ResourceConsumption(
          Utils.byteStringAsBytes("50G"),
          5000,
          Utils.byteStringAsBytes("5G"),
          20)).asJava)

    val rc1 =
      ResourceConsumption(
        Utils.byteStringAsBytes("80G"),
        0,
        0,
        0)

    rc1.withSubResourceConsumptions(
      Map(
        "app3" -> ResourceConsumption(
          Utils.byteStringAsBytes("80G"),
          0,
          0,
          0)).asJava)

    statusSystem1.updateApplicationInfo("app1", user, extraInfo)
    statusSystem1.updateApplicationInfo("app2", user, extraInfo)
    statusSystem1.updateApplicationInfo("app3", user, extraInfo)
    addUserConsumption(user, rc)
    addUserConsumption(user1, rc1)

    quotaManager1.updateResourceConsumption()
    val res1 = quotaManager1.checkUserQuotaStatus(user)
    val res2 = quotaManager1.checkApplicationQuotaStatus("app1")
    val res3 = quotaManager1.checkApplicationQuotaStatus("app2")
    val res4 = quotaManager1.checkApplicationQuotaStatus("app3")
    assert(res1 == CheckQuotaResponse(
      false,
      s"User storage usage reach threshold. " +
        s"User: `tenant_01`.`Jerry`.  " +
        s"DISK_BYTES_WRITTEN(200.0 GiB) exceeds quota(100.0 GiB). " +
        s"DISK_FILE_COUNT(20000) exceeds quota(10000). " +
        s"HDFS_BYTES_WRITTEN(30.0 GiB) exceeds quota(10.0 GiB). "))
    assert(res2 == CheckQuotaResponse(
      false,
      "User storage usage reach threshold. " +
        "User: `tenant_01`.`Jerry`.  " +
        "Used: ResourceConsumption(" +
        "diskBytesWritten: 150.0 GiB, " +
        "diskFileCount: 15000, " +
        "hdfsBytesWritten: 25.0 GiB, " +
        "hdfsFileCount: 20, " +
        "s3BytesWritten: 0.0 B, " +
        "s3FileCount: 0, " +
        "ossBytesWritten: 0.0 B, " +
        "ossFileCount: 0), " +
        "Threshold: " +
        "Quota[" +
        "diskBytesWritten=100.0 GiB, " +
        "diskFileCount=10000, " +
        "hdfsBytesWritten=10.0 GiB, " +
        "hdfsFileCount=9223372036854775807]"))
    assert(res3 == CheckQuotaResponse(true, ""))
    assert(res4 == CheckQuotaResponse(
      false,
      "User storage usage reach threshold. " +
        "User: `tenant_01`.`John`.  Used: " +
        "ResourceConsumption(" +
        "diskBytesWritten: 80.0 GiB, " +
        "diskFileCount: 0, " +
        "hdfsBytesWritten: 0.0 B, " +
        "hdfsFileCount: 0, " +
        "s3BytesWritten: 0.0 B, " +
        "s3FileCount: 0, " +
        "ossBytesWritten: 0.0 B, " +
        "ossFileCount: 0), " +
        "Threshold: " +
        "Quota[" +
        "diskBytesWritten=10.0 GiB, " +
        "diskFileCount=1000, " +
        "hdfsBytesWritten=10.0 GiB, " +
        "hdfsFileCount=9223372036854775807]"))

    clearUserConsumption()
  }

  test("test tenant level conf") {
    val conf1 = new CelebornConf()
    conf1.set(CelebornConf.DYNAMIC_CONFIG_STORE_BACKEND, "FS")
    conf1.set(
      CelebornConf.DYNAMIC_CONFIG_STORE_FS_PATH.key,
      getTestResourceFile("dynamicConfig-quota-3.yaml").getPath)
    val rpcEnv = RpcEnv.create(
      "test-rpc",
      "rpc",
      "localhost",
      9003,
      conf,
      "master",
      None)
    val statusSystem1 = new SingleMasterMetaManager(rpcEnv, conf)
    statusSystem1.workersMap.put(worker.toUniqueId, worker)
    val quotaManager1 = new QuotaManager(
      statusSystem1,
      new MasterSource(conf1),
      resourceConsumptionSource,
      conf1,
      new FsConfigServiceImpl(conf1))

    val user1 = UserIdentifier("tenant_01", "Jerry")
    val user2 = UserIdentifier("tenant_01", "John")

    val rc1 =
      ResourceConsumption(
        Utils.byteStringAsBytes("230G"),
        0,
        0,
        0)
    rc1.withSubResourceConsumptions(
      Map(
        "app1" -> ResourceConsumption(
          Utils.byteStringAsBytes("150G"),
          0,
          0,
          0),
        "app2" -> ResourceConsumption(
          Utils.byteStringAsBytes("80G"),
          0,
          0,
          0)).asJava)

    val rc2 =
      ResourceConsumption(
        Utils.byteStringAsBytes("220G"),
        0,
        0,
        0)

    rc2.withSubResourceConsumptions(
      Map(
        "app3" -> ResourceConsumption(
          Utils.byteStringAsBytes("150G"),
          0,
          0,
          0),
        "app4" -> ResourceConsumption(
          Utils.byteStringAsBytes("70G"),
          0,
          0,
          0)).asJava)

    statusSystem1.updateApplicationInfo("app1", user1, extraInfo)
    statusSystem1.updateApplicationInfo("app2", user1, extraInfo)
    statusSystem1.updateApplicationInfo("app3", user2, extraInfo)
    addUserConsumption(user1, rc1)
    addUserConsumption(user2, rc2)

    quotaManager1.updateResourceConsumption()
    val res1 = quotaManager1.checkUserQuotaStatus(user1)
    val res2 = quotaManager1.checkUserQuotaStatus(user2)
    val res3 = quotaManager1.checkApplicationQuotaStatus("app1")
    val res4 = quotaManager1.checkApplicationQuotaStatus("app2")
    val res5 = quotaManager1.checkApplicationQuotaStatus("app3")
    val res6 = quotaManager1.checkApplicationQuotaStatus("app4")
    assert(res1 == CheckQuotaResponse(
      false,
      "" +
        "User storage usage reach threshold. " +
        "User: `tenant_01`.`Jerry`.  DISK_BYTES_WRITTEN(230.0 GiB) exceeds quota(100.0 GiB). "))
    assert(res2 == CheckQuotaResponse(
      false,
      "User storage usage reach threshold. " +
        "User: `tenant_01`.`John`.  DISK_BYTES_WRITTEN(220.0 GiB) exceeds quota(100.0 GiB). "))
    assert(res3 == CheckQuotaResponse(
      false,
      "User storage usage reach threshold. " +
        "User: `tenant_01`.`Jerry`.  " +
        "Used: ResourceConsumption(" +
        "diskBytesWritten: 150.0 GiB, " +
        "diskFileCount: 0, " +
        "hdfsBytesWritten: 0.0 B, " +
        "hdfsFileCount: 0, " +
        "s3BytesWritten: 0.0 B, " +
        "s3FileCount: 0, " +
        "ossBytesWritten: 0.0 B, " +
        "ossFileCount: 0), " +
        "Threshold: Quota[" +
        "diskBytesWritten=100.0 GiB, " +
        "diskFileCount=10000, " +
        "hdfsBytesWritten=8.0 EiB, " +
        "hdfsFileCount=9223372036854775807]"))
    assert(res4 == CheckQuotaResponse(
      false,
      "Tenant storage usage reach threshold. " +
        "Tenant: tenant_01.  " +
        "Used: ResourceConsumption(" +
        "diskBytesWritten: 80.0 GiB, " +
        "diskFileCount: 0, " +
        "hdfsBytesWritten: 0.0 B, " +
        "hdfsFileCount: 0, " +
        "s3BytesWritten: 0.0 B, " +
        "s3FileCount: 0, " +
        "ossBytesWritten: 0.0 B, " +
        "ossFileCount: 0), " +
        "Threshold: Quota[" +
        "diskBytesWritten=150.0 GiB, " +
        "diskFileCount=1500, " +
        "hdfsBytesWritten=8.0 EiB, " +
        "hdfsFileCount=9223372036854775807]"))
    assert(res5 == CheckQuotaResponse(
      false,
      "User storage usage reach threshold. " +
        "User: `tenant_01`.`John`.  " +
        "Used: ResourceConsumption(" +
        "diskBytesWritten: 150.0 GiB, " +
        "diskFileCount: 0, " +
        "hdfsBytesWritten: 0.0 B, " +
        "hdfsFileCount: 0, " +
        "s3BytesWritten: 0.0 B, " +
        "s3FileCount: 0, " +
        "ossBytesWritten: 0.0 B, " +
        "ossFileCount: 0), " +
        "Threshold: Quota[" +
        "diskBytesWritten=100.0 GiB, " +
        "diskFileCount=10000, " +
        "hdfsBytesWritten=8.0 EiB, " +
        "hdfsFileCount=9223372036854775807]"))
    assert(res6 == CheckQuotaResponse(true, ""))
    clearUserConsumption()
  }

  test("test release cluster-interrupted applications once cluster quota recovers") {
    val qm = new IsolatedQuotaManager(
      """- level: SYSTEM
        |  config:
        |    celeborn.quota.cluster.diskBytesWritten: 100G
        |    celeborn.quota.interruptShuffle.enabled: true
        |""".stripMargin)
    try {
      val user = UserIdentifier("tenant_c", "user_c")
      qm.registerApps(user, "c_app1", "c_app2")
      qm.setConsumption(user, "c_app1" -> 60, "c_app2" -> 50)
      qm.update()
      assertFalse(qm.isAppAvailable("c_app1"))
      assertTrue(qm.isAppAvailable("c_app2"))
      assertTrue(qm.appStatus("c_app1").exceedReason.startsWith(QuotaStatus.CLUSTER_EXHAUSTED))

      // Still exceeded: the interrupted application must stay interrupted.
      qm.update()
      assertFalse(qm.isAppAvailable("c_app1"))
      assertTrue(qm.isAppAvailable("c_app2"))

      // Recovered: the interrupted application is released.
      qm.setConsumption(user, "c_app1" -> 30, "c_app2" -> 20)
      qm.update()
      assertTrue(qm.isAppAvailable("c_app1"))
      assertTrue(qm.isAppAvailable("c_app2"))
      assertTrue(qm.quotaManager.appQuotaStatus.isEmpty)
    } finally {
      qm.close()
    }
  }

  test("test release tenant-interrupted applications once tenant quota recovers") {
    val qm = new IsolatedQuotaManager(
      """- level: SYSTEM
        |  config:
        |    celeborn.quota.interruptShuffle.enabled: true
        |- tenantId: tenant_t
        |  level: TENANT
        |  config:
        |    celeborn.quota.tenant.diskBytesWritten: 100G
        |""".stripMargin)
    try {
      val user1 = UserIdentifier("tenant_t", "user_t1")
      val user2 = UserIdentifier("tenant_t", "user_t2")
      qm.registerApps(user1, "t_app1")
      qm.registerApps(user2, "t_app2")
      qm.setConsumption(user1, "t_app1" -> 80)
      qm.setConsumption(user2, "t_app2" -> 40)
      qm.update()
      assertFalse(qm.isAppAvailable("t_app1"))
      assertTrue(qm.isAppAvailable("t_app2"))
      assertTrue(qm.appStatus("t_app1").exceedReason.startsWith(QuotaStatus.TENANT_EXHAUSTED))

      qm.setConsumption(user1, "t_app1" -> 30)
      qm.update()
      assertTrue(qm.isAppAvailable("t_app1"))
      assertTrue(qm.isAppAvailable("t_app2"))
    } finally {
      qm.close()
    }
  }

  test("test release user-interrupted applications once user quota recovers") {
    val qm = new IsolatedQuotaManager(
      """- level: SYSTEM
        |  config:
        |    celeborn.quota.user.diskBytesWritten: 100G
        |    celeborn.quota.interruptShuffle.enabled: true
        |""".stripMargin)
    try {
      val user = UserIdentifier("tenant_u", "user_u")
      qm.registerApps(user, "u_app1", "u_app2")
      qm.setConsumption(user, "u_app1" -> 80, "u_app2" -> 40)
      qm.update()
      assertFalse(qm.isAppAvailable("u_app1"))
      assertTrue(qm.isAppAvailable("u_app2"))
      assertTrue(qm.appStatus("u_app1").exceedReason.startsWith(QuotaStatus.USER_EXHAUSTED))

      qm.setConsumption(user, "u_app1" -> 30, "u_app2" -> 40)
      qm.update()
      assertTrue(qm.isAppAvailable("u_app1"))
      assertTrue(qm.isAppAvailable("u_app2"))
    } finally {
      qm.close()
    }
  }

  test("test release interrupted applications of a user without consumption") {
    val qm = new IsolatedQuotaManager(
      """- level: SYSTEM
        |  config:
        |    celeborn.quota.user.diskBytesWritten: 100G
        |    celeborn.quota.interruptShuffle.enabled: true
        |""".stripMargin)
    try {
      val user = UserIdentifier("tenant_z", "user_z")
      qm.registerApps(user, "z_app1", "z_app2")

      // The user reports zero consumption.
      qm.setConsumption(user, "z_app1" -> 80, "z_app2" -> 40)
      qm.update()
      assertFalse(qm.isAppAvailable("z_app1"))
      qm.setConsumption(user, "z_app1" -> 0, "z_app2" -> 0)
      qm.update()
      assertTrue(qm.isAppAvailable("z_app1"))

      // The user is no longer reported by any worker at all.
      qm.setConsumption(user, "z_app1" -> 80, "z_app2" -> 40)
      qm.update()
      assertFalse(qm.isAppAvailable("z_app1"))
      qm.removeConsumption(user)
      qm.update()
      assertFalse(qm.quotaManager.userQuotaStatus.containsKey(user))
      assertTrue(qm.isAppAvailable("z_app1"))
      assertTrue(qm.isAppAvailable("z_app2"))
    } finally {
      qm.close()
    }
  }

  test("test release interrupted applications once interruptShuffle is disabled") {
    val yaml =
      """- level: SYSTEM
        |  config:
        |    celeborn.quota.user.diskBytesWritten: 100G
        |    celeborn.quota.interruptShuffle.enabled: %s
        |""".stripMargin
    val qm = new IsolatedQuotaManager(yaml.format("true"))
    try {
      val user = UserIdentifier("tenant_d", "user_d")
      qm.registerApps(user, "d_app1", "d_app2")
      qm.setConsumption(user, "d_app1" -> 80, "d_app2" -> 40)
      qm.update()
      assertFalse(qm.isAppAvailable("d_app1"))

      // The user quota is still exceeded, but applications must no longer be interrupted.
      qm.updateConfig(yaml.format("false"))
      qm.update()
      assertFalse(qm.quotaManager.checkUserQuotaStatus(user).isAvailable)
      assertTrue(qm.isAppAvailable("d_app1"))
      assertTrue(qm.isAppAvailable("d_app2"))
    } finally {
      qm.close()
    }
  }

  test("test release only applications whose own quota scope recovers") {
    val qm = new IsolatedQuotaManager(
      """- level: SYSTEM
        |  config:
        |    celeborn.quota.cluster.diskBytesWritten: 300G
        |    celeborn.quota.interruptShuffle.enabled: true
        |- tenantId: tenant_m
        |  level: TENANT
        |  config:
        |    celeborn.quota.tenant.diskBytesWritten: 150G
        |  users:
        |    - name: jerry
        |      config:
        |        celeborn.quota.user.diskBytesWritten: 100G
        |""".stripMargin)
    try {
      val jerry = UserIdentifier("tenant_m", "jerry")
      val john = UserIdentifier("tenant_m", "john")
      val alice = UserIdentifier("tenant_o", "alice")
      qm.registerApps(jerry, "m_app1", "m_app2")
      qm.registerApps(john, "m_app3")
      qm.registerApps(alice, "m_app4")

      // jerry: 230G >= 100G, so m_app1 (150G) is interrupted by the user quota.
      // tenant_m: 300G - 150G = 150G >= 150G, so m_app2 (80G) is interrupted by the tenant quota.
      // cluster: 550G - 150G - 80G = 320G >= 300G, so m_app4 (250G) is interrupted by the
      // cluster quota.
      qm.setConsumption(jerry, "m_app1" -> 150, "m_app2" -> 80)
      qm.setConsumption(john, "m_app3" -> 70)
      qm.setConsumption(alice, "m_app4" -> 250)
      qm.update()
      assertTrue(qm.appStatus("m_app1").exceedReason.startsWith(QuotaStatus.USER_EXHAUSTED))
      assertTrue(qm.appStatus("m_app2").exceedReason.startsWith(QuotaStatus.TENANT_EXHAUSTED))
      assertTrue(qm.appStatus("m_app4").exceedReason.startsWith(QuotaStatus.CLUSTER_EXHAUSTED))
      assertTrue(qm.isAppAvailable("m_app3"))

      // Only the cluster recovers (250G < 300G): user and tenant interrupted applications stay.
      qm.setConsumption(john, "m_app3" -> 10)
      qm.setConsumption(alice, "m_app4" -> 10)
      qm.update()
      assertTrue(qm.isAppAvailable("m_app4"))
      assertFalse(qm.isAppAvailable("m_app1"))
      assertFalse(qm.isAppAvailable("m_app2"))
      assertTrue(qm.isAppAvailable("m_app3"))

      // The user and the tenant recover too.
      qm.setConsumption(jerry, "m_app1" -> 30, "m_app2" -> 20)
      qm.update()
      Seq("m_app1", "m_app2", "m_app3", "m_app4").foreach(app => assertTrue(qm.isAppAvailable(app)))
    } finally {
      qm.close()
    }
  }

  test("test count identical consumption reports of different workers") {
    val qm = new IsolatedQuotaManager(
      """- level: SYSTEM
        |  config:
        |    celeborn.quota.cluster.diskBytesWritten: 100G
        |    celeborn.quota.interruptShuffle.enabled: true
        |""".stripMargin)
    try {
      val user = UserIdentifier("tenant_w", "user_w")
      qm.registerApps(user, "w_app1")
      qm.setWorkerConsumption(0, user, "w_app1" -> 60)
      qm.setWorkerConsumption(1, user, "w_app1" -> 50)
      qm.update()
      assertFalse(qm.isAppAvailable("w_app1"))

      // Still 110G in total, so the application must stay interrupted.
      qm.setWorkerConsumption(0, user, "w_app1" -> 55)
      qm.setWorkerConsumption(1, user, "w_app1" -> 55)
      qm.update()
      assertFalse(qm.isAppAvailable("w_app1"))
    } finally {
      qm.close()
    }
  }

  test("test keep counting consumption of excluded workers") {
    val qm = new IsolatedQuotaManager(
      """- level: SYSTEM
        |  config:
        |    celeborn.quota.cluster.diskBytesWritten: 100G
        |    celeborn.quota.interruptShuffle.enabled: true
        |""".stripMargin)
    try {
      val user = UserIdentifier("tenant_e", "user_e")
      qm.registerApps(user, "e_app1")
      qm.setWorkerConsumption(0, user, "e_app1" -> 60)
      qm.setWorkerConsumption(1, user, "e_app1" -> 50)
      qm.update()
      assertFalse(qm.isAppAvailable("e_app1"))

      // The excluded worker still holds its shuffle files.
      qm.excludeWorker(1)
      qm.update()
      assertFalse(qm.isAppAvailable("e_app1"))
    } finally {
      qm.close()
    }
  }

  test("test keep application interrupted when it is handed over from user to tenant quota") {
    var qm: IsolatedQuotaManager = null
    @volatile var checkTenant = false
    @volatile var availableDuringTenantCheck = true
    qm = new IsolatedQuotaManager(
      """- level: SYSTEM
        |  config:
        |    celeborn.quota.user.diskBytesWritten: 100G
        |    celeborn.quota.interruptShuffle.enabled: true
        |- tenantId: tenant_h
        |  level: TENANT
        |  config:
        |    celeborn.quota.tenant.diskBytesWritten: 150G
        |""".stripMargin,
      // An application heartbeat between the user and the tenant decisions.
      () => if (checkTenant) availableDuringTenantCheck = qm.isAppAvailable("h_app1"))
    try {
      val user1 = UserIdentifier("tenant_h", "user_h1")
      val user2 = UserIdentifier("tenant_h", "user_h2")
      qm.registerApps(user1, "h_app1", "h_app2")
      qm.registerApps(user2, "h_app3")

      // user_h1: 120G >= 100G, so h_app1 (80G) is interrupted by the user quota.
      // tenant_h: 190G - 80G = 110G < 150G.
      qm.setConsumption(user1, "h_app1" -> 80, "h_app2" -> 40)
      qm.setConsumption(user2, "h_app3" -> 70)
      qm.update()
      assertTrue(qm.appStatus("h_app1").exceedReason.startsWith(QuotaStatus.USER_EXHAUSTED))

      // user_h1 recovers (90G < 100G), but tenant_h is exceeded (160G >= 150G), so h_app1 is
      // interrupted by the tenant quota instead, without being released in between.
      qm.setConsumption(user1, "h_app1" -> 80, "h_app2" -> 10)
      checkTenant = true
      qm.update()
      assertFalse(availableDuringTenantCheck)
      assertFalse(qm.isAppAvailable("h_app1"))
      assertTrue(qm.appStatus("h_app1").exceedReason.startsWith(QuotaStatus.TENANT_EXHAUSTED))
      assertTrue(qm.isAppAvailable("h_app2"))
      assertTrue(qm.isAppAvailable("h_app3"))
    } finally {
      qm.close()
    }
  }

  test("test use one tenant quota value for breach detection and application selection") {
    val yaml =
      """- level: SYSTEM
        |  config:
        |    celeborn.quota.interruptShuffle.enabled: true
        |- tenantId: tenant_q
        |  level: TENANT
        |  config:
        |    celeborn.quota.tenant.diskBytesWritten: %s
        |""".stripMargin
    var qm: IsolatedQuotaManager = null
    // Not armed for the initial scheduled update.
    @volatile var armed = false
    @volatile var refreshed = false
    qm = new IsolatedQuotaManager(
      yaml.format("180G"),
      // The tenant quota is refreshed right after it is read during the update.
      afterQuotaRead = scope =>
        if (scope == "tenant" && armed && !refreshed) {
          refreshed = true
          qm.updateConfig(yaml.format("100G"))
        })
    try {
      val users = (1 to 3).map(i => UserIdentifier("tenant_q", s"user_q$i"))
      users.zipWithIndex.foreach { case (user, i) => qm.registerApps(user, s"q_app${i + 1}") }
      // tenant_q: 250G >= 180G, so only q_app1 (100G) is interrupted: 150G < 180G.
      qm.setConsumption(users(0), "q_app1" -> 100)
      qm.setConsumption(users(1), "q_app2" -> 90)
      qm.setConsumption(users(2), "q_app3" -> 60)
      armed = true
      qm.update()
      assertTrue(refreshed)
      assertTrue(qm.appStatus("q_app1").exceedReason.contains("diskBytesWritten=180.0 GiB"))
      assertTrue(qm.isAppAvailable("q_app2"))
      assertTrue(qm.isAppAvailable("q_app3"))
    } finally {
      qm.close()
    }
  }

  test("test use one cluster quota value for breach detection and application selection") {
    val yaml =
      """- level: SYSTEM
        |  config:
        |    celeborn.quota.cluster.diskBytesWritten: %s
        |    celeborn.quota.interruptShuffle.enabled: true
        |""".stripMargin
    var qm: IsolatedQuotaManager = null
    // Not armed for the initial scheduled update.
    @volatile var armed = false
    @volatile var refreshed = false
    qm = new IsolatedQuotaManager(
      yaml.format("100G"),
      // The cluster quota is refreshed right after it is read during the update.
      afterQuotaRead = scope =>
        if (scope == "cluster" && armed && !refreshed) {
          refreshed = true
          qm.updateConfig(yaml.format("180G"))
        })
    try {
      val users = (1 to 3).map(i => UserIdentifier(s"tenant_k$i", s"user_k$i"))
      users.zipWithIndex.foreach { case (user, i) => qm.registerApps(user, s"k_app${i + 1}") }
      // cluster: 250G >= 100G, so k_app1 (100G) and k_app2 (90G) are interrupted: 60G < 100G.
      qm.setConsumption(users(0), "k_app1" -> 100)
      qm.setConsumption(users(1), "k_app2" -> 90)
      qm.setConsumption(users(2), "k_app3" -> 60)
      armed = true
      qm.update()
      assertTrue(refreshed)
      assertTrue(qm.quotaManager.clusterQuotaStatus.exceedReason.contains("quota(100.0 GiB)"))
      assertTrue(qm.appStatus("k_app1").exceedReason.contains("diskBytesWritten=100.0 GiB"))
      assertTrue(qm.appStatus("k_app2").exceedReason.contains("diskBytesWritten=100.0 GiB"))
      assertTrue(qm.isAppAvailable("k_app3"))
    } finally {
      qm.close()
    }
  }

  test("test do not bring back an application lost while its interruption is staged") {
    var qm: IsolatedQuotaManager = null
    @volatile var loseApp = false
    qm = new IsolatedQuotaManager(
      """- level: SYSTEM
        |  config:
        |    celeborn.quota.user.diskBytesWritten: 100G
        |    celeborn.quota.interruptShuffle.enabled: true
        |- tenantId: tenant_l
        |  level: TENANT
        |  config:
        |    celeborn.quota.tenant.diskBytesWritten: 100G
        |""".stripMargin,
      // Lost after its user quota interruption is staged, before it is published.
      () => if (loseApp) qm.loseApp("l_app1"))
    try {
      val user = UserIdentifier("tenant_l", "user_l")
      qm.registerApps(user, "l_app1", "l_app2")
      // user_l: 120G >= 100G, so l_app1 (80G) is interrupted by the user quota.
      qm.setConsumption(user, "l_app1" -> 80, "l_app2" -> 40)
      loseApp = true
      qm.update()
      assertFalse(qm.quotaManager.appQuotaStatus.containsKey("l_app1"))
      assertTrue(qm.isAppAvailable("l_app2"))
    } finally {
      qm.close()
    }
  }

  test("test apply the enable flag of each quota scope to interruption and recovery") {
    val yaml =
      """- level: SYSTEM
        |  config:
        |    celeborn.quota.user.enabled: %s
        |    celeborn.quota.user.diskBytesWritten: 100G
        |    celeborn.quota.interruptShuffle.enabled: true
        |- tenantId: tenant_s
        |  level: TENANT
        |  config:
        |    celeborn.quota.tenant.diskBytesWritten: 150G
        |""".stripMargin
    val qm = new IsolatedQuotaManager(yaml.format("true"))
    try {
      val user = UserIdentifier("tenant_s", "user_s")
      qm.registerApps(user, "s_app1", "s_app2")
      // user_s: 120G >= 100G, so s_app1 (80G) is interrupted by the user quota.
      qm.setConsumption(user, "s_app1" -> 80, "s_app2" -> 40)
      qm.update()
      assertTrue(qm.appStatus("s_app1").exceedReason.startsWith(QuotaStatus.USER_EXHAUSTED))

      // The user quota is disabled while it is still exceeded: s_app1 is released.
      qm.updateConfig(yaml.format("false"))
      qm.update()
      assertTrue(qm.quotaManager.checkUserQuotaStatus(user).isAvailable)
      assertTrue(qm.isAppAvailable("s_app1"))
      assertTrue(qm.isAppAvailable("s_app2"))

      // tenant_s: 170G >= 150G, so s_app2 (90G) is interrupted by the still enabled tenant quota.
      qm.setConsumption(user, "s_app1" -> 80, "s_app2" -> 90)
      qm.update()
      assertTrue(qm.isAppAvailable("s_app1"))
      assertTrue(qm.appStatus("s_app2").exceedReason.startsWith(QuotaStatus.TENANT_EXHAUSTED))
    } finally {
      qm.close()
    }
  }

  test("test do not bring back an application lost while its interruption is published") {
    var qm: IsolatedQuotaManager = null
    @volatile var armed = false
    var appLoss: Thread = null
    qm = new IsolatedQuotaManager(
      """- level: SYSTEM
        |  config:
        |    celeborn.quota.user.diskBytesWritten: 100G
        |    celeborn.quota.interruptShuffle.enabled: true
        |""".stripMargin,
      // Lost by another thread after p_app1 is seen registered, before its status is published.
      afterRegisteredCheck = appId =>
        if (armed && appId == "p_app1") {
          armed = false
          appLoss = startThread(qm.loseApp("p_app1"))
          waitUntilBlockedOrDone(appLoss)
        })
    try {
      val user = UserIdentifier("tenant_p", "user_p")
      qm.registerApps(user, "p_app1", "p_app2")
      qm.setConsumption(user, "p_app1" -> 80, "p_app2" -> 40)
      armed = true
      qm.update()
      assertTrue(appLoss != null)
      appLoss.join()
      assertFalse(qm.quotaManager.appQuotaStatus.containsKey("p_app1"))
    } finally {
      qm.close()
    }
  }

  test("test do not bring back an application lost while it is handed over to another quota") {
    var qm: IsolatedQuotaManager = null
    @volatile var loseApp = false
    qm = new IsolatedQuotaManager(
      """- level: SYSTEM
        |  config:
        |    celeborn.quota.user.diskBytesWritten: 100G
        |    celeborn.quota.interruptShuffle.enabled: true
        |- tenantId: tenant_o
        |  level: TENANT
        |  config:
        |    celeborn.quota.tenant.diskBytesWritten: 150G
        |""".stripMargin,
      // Lost after the tenant quota selected it, before the new status is published.
      afterTenantCheck = () => if (loseApp) qm.loseApp("o_app1"))
    try {
      val user1 = UserIdentifier("tenant_o", "user_o1")
      val user2 = UserIdentifier("tenant_o", "user_o2")
      qm.registerApps(user1, "o_app1")
      qm.registerApps(user2, "o_app2")
      // user_o1: 110G >= 100G, so o_app1 is interrupted by the user quota.
      qm.setConsumption(user1, "o_app1" -> 110)
      qm.setConsumption(user2, "o_app2" -> 10)
      qm.update()
      assertTrue(qm.appStatus("o_app1").exceedReason.startsWith(QuotaStatus.USER_EXHAUSTED))

      // The user quota recovers, but tenant_o: 160G >= 150G selects o_app1 (90G) again.
      qm.setConsumption(user1, "o_app1" -> 90)
      qm.setConsumption(user2, "o_app2" -> 70)
      loseApp = true
      qm.update()
      assertFalse(qm.quotaManager.appQuotaStatus.containsKey("o_app1"))
    } finally {
      qm.close()
    }
  }

  test("test drop the status of a lost application that handleAppLost was not called for") {
    val qm = new IsolatedQuotaManager(
      """- level: SYSTEM
        |  config:
        |    celeborn.quota.user.diskBytesWritten: 100G
        |    celeborn.quota.interruptShuffle.enabled: true
        |""".stripMargin)
    try {
      val user = UserIdentifier("tenant_f", "user_f")
      qm.registerApps(user, "f_app1")
      qm.setConsumption(user, "f_app1" -> 110)
      qm.update()
      assertFalse(qm.isAppAvailable("f_app1"))

      // A follower master only applies the application loss to its metadata.
      qm.statusSystem.updateAppLostMeta("f_app1")
      qm.update()
      assertFalse(qm.quotaManager.appQuotaStatus.containsKey("f_app1"))
    } finally {
      qm.close()
    }
  }

  test("test a partly applied worker heartbeat does not release interrupted applications") {
    val qm = new IsolatedQuotaManager(
      """- level: SYSTEM
        |  config:
        |    celeborn.quota.cluster.diskBytesWritten: 100G
        |    celeborn.quota.interruptShuffle.enabled: true
        |""".stripMargin)
    try {
      val user1 = UserIdentifier("tenant_h1", "user_h1")
      val user2 = UserIdentifier("tenant_h2", "user_h2")
      qm.registerApps(user1, "h1_app")
      qm.setConsumption(user1, "h1_app" -> 110)
      qm.update()
      assertFalse(qm.isAppAvailable("h1_app"))

      // The next report replaces 110G of user_h1 with 110G of user_h2. It is paused after the
      // usage of user_h1 is cleared, before the usage of user_h2 is added.
      val paused = new CountDownLatch(1)
      val resume = new CountDownLatch(1)
      val report = new util.HashMap[UserIdentifier, ResourceConsumption]() {
        override def entrySet(): util.Set[util.Map.Entry[UserIdentifier, ResourceConsumption]] = {
          paused.countDown()
          resume.await()
          super.entrySet()
        }
      }
      report.put(user2, ResourceConsumption(Utils.byteStringAsBytes("110G"), 0, 0, 0))
      val heartbeat = startThread(qm.reportConsumption(0, report))
      assertTrue(paused.await(30, TimeUnit.SECONDS))
      val update = startThread(qm.update())
      waitUntilBlockedOrDone(update)
      resume.countDown()
      heartbeat.join()
      update.join()

      // Both complete reports exceed the cluster quota.
      assertTrue(qm.quotaManager.clusterQuotaStatus.exceed)
      assertFalse(qm.isAppAvailable("h1_app"))
    } finally {
      qm.close()
    }
  }

  test("test a quota that is not positive does not interrupt more applications") {
    val qm = new IsolatedQuotaManager(
      """- level: SYSTEM
        |  config:
        |    celeborn.quota.user.diskBytesWritten: 100G
        |    celeborn.quota.user.diskFileCount: 0
        |    celeborn.quota.interruptShuffle.enabled: true
        |""".stripMargin)
    try {
      val user = UserIdentifier("tenant_z", "user_z")
      qm.registerApps(user, "z_app1", "z_app2", "z_app3")
      // user_z: 111G >= 100G, and 41G is left without z_app1.
      qm.setConsumption(user, "z_app1" -> 70, "z_app2" -> 40, "z_app3" -> 1)
      qm.update()
      assertFalse(qm.isAppAvailable("z_app1"))
      assertTrue(qm.isAppAvailable("z_app2"))
      assertTrue(qm.isAppAvailable("z_app3"))
    } finally {
      qm.close()
    }
  }

  private def startThread(body: => Unit): Thread = {
    val thread = new Thread(new Runnable { override def run(): Unit = body })
    thread.setDaemon(true)
    thread.start()
    thread
  }

  /** Waits until the thread waits for a lock, or finished because nothing held it back. */
  private def waitUntilBlockedOrDone(thread: Thread): Unit =
    while (thread.getState != Thread.State.BLOCKED && thread.isAlive) {
      Thread.sleep(1)
    }

  /**
   * A [[QuotaManager]] with its own workers, meta manager and dynamic config file, so that a test
   * can change the reported consumption and the quota config across update cycles without
   * interfering with the shared fixtures of this suite.
   */
  private class IsolatedQuotaManager(
      initialConfig: String,
      beforeTenantCheck: () => Unit = () => (),
      afterQuotaRead: String => Unit = _ => (),
      afterTenantCheck: () => Unit = () => (),
      afterRegisteredCheck: String => Unit = _ => ()) {
    private val configDir = Utils.createTempDir(namePrefix = "quota-manager-suite")
    private val configFile = new File(configDir, "dynamicConfig.yaml")
    writeConfig(initialConfig)

    private val isolatedConf = new CelebornConf()
    isolatedConf.set(CelebornConf.DYNAMIC_CONFIG_STORE_BACKEND, "FS")
    isolatedConf.set(CelebornConf.DYNAMIC_CONFIG_STORE_FS_PATH.key, configFile.getPath)
    // Updates are driven by the test only.
    isolatedConf.set(CelebornConf.MASTER_RESOURCE_CONSUMPTION_INTERVAL.key, "1h")

    private val configService = new FsConfigServiceImpl(isolatedConf)
    private val isolatedRpcEnv =
      RpcEnv.create("test-rpc", "rpc", "localhost", 0, isolatedConf, "master", None)
    val statusSystem = new SingleMasterMetaManager(isolatedRpcEnv, isolatedConf)
    private val isolatedWorkers = Seq(
      new WorkerInfo("localhost", 20001, 20002, 20003, 20004),
      new WorkerInfo("localhost", 20011, 20012, 20013, 20014))
    isolatedWorkers.foreach { worker =>
      statusSystem.workersMap.put(worker.toUniqueId, worker)
      statusSystem.availableWorkers.add(worker)
    }

    val quotaManager = new QuotaManager(
      statusSystem,
      new MasterSource(isolatedConf),
      new ResourceConsumptionSource(isolatedConf, Role.MASTER),
      isolatedConf,
      configService) {
      override def getUserStorageQuota(user: UserIdentifier): StorageQuota = {
        val quota = super.getUserStorageQuota(user)
        afterQuotaRead("user")
        quota
      }

      override def getTenantStorageQuota(tenantId: String): StorageQuota = {
        val quota = super.getTenantStorageQuota(tenantId)
        afterQuotaRead("tenant")
        quota
      }

      override def getClusterStorageQuota: StorageQuota = {
        val quota = super.getClusterStorageQuota
        afterQuotaRead("cluster")
        quota
      }

      override def checkTenantResourceConsumption(
          tenantId: String,
          consumptions: Seq[(
              Option[Seq[(String, ResourceConsumption)]],
              Seq[ResourceConsumption])],
          usedResourceConsumption: ResourceConsumption,
          tenantQuota: StorageQuota,
          nextAppQuotaStatus: util.Map[String, AppQuotaStatus])
          : Seq[(String, ResourceConsumption)] = {
        beforeTenantCheck()
        val appConsumptions = super.checkTenantResourceConsumption(
          tenantId,
          consumptions,
          usedResourceConsumption,
          tenantQuota,
          nextAppQuotaStatus)
        afterTenantCheck()
        appConsumptions
      }

      override private[quota] def isAppRegistered(appId: String): Boolean = {
        val registered = super.isAppRegistered(appId)
        afterRegisteredCheck(appId)
        registered
      }
    }
    // Wait for the initial scheduled update, so that it can not race with the test's updates.
    quotaManager.quotaChecker.submit(new Runnable { override def run(): Unit = {} }).get()

    def registerApps(user: UserIdentifier, appIds: String*): Unit =
      appIds.foreach(statusSystem.updateApplicationInfo(_, user, extraInfo))

    /** Reports the disk bytes written, in GiB, of each application of the user. */
    def setConsumption(user: UserIdentifier, appDiskGiB: (String, Long)*): Unit =
      setWorkerConsumption(0, user, appDiskGiB: _*)

    /** Reports, from the given worker, the disk bytes written in GiB of each application. */
    def setWorkerConsumption(
        workerIndex: Int,
        user: UserIdentifier,
        appDiskGiB: (String, Long)*): Unit = {
      val appConsumptions = appDiskGiB.map { case (appId, gib) =>
        appId -> ResourceConsumption(Utils.byteStringAsBytes(s"${gib}G"), 0, 0, 0)
      }.toMap
      val userConsumption =
        appConsumptions.values.foldLeft(ResourceConsumption(0, 0, 0, 0))(_ add _)
      userConsumption.withSubResourceConsumptions(appConsumptions.asJava)
      isolatedWorkers(workerIndex).userResourceConsumption.put(user, userConsumption)
    }

    /** Reports the consumption of the given worker the way its heartbeat does. */
    def reportConsumption(
        workerIndex: Int,
        report: util.Map[UserIdentifier, ResourceConsumption]): Unit = {
      val worker = isolatedWorkers(workerIndex)
      statusSystem.updateWorkerResourceConsumptions(
        worker.host,
        worker.rpcPort,
        worker.pushPort,
        worker.fetchPort,
        worker.replicatePort,
        report,
        worker.registrationId,
        false)
    }

    /** Loses the application the way `Master.handleApplicationLost` does. */
    def loseApp(appId: String): Unit = {
      statusSystem.updateAppLostMeta(appId)
      quotaManager.handleAppLost(appId)
    }

    def removeConsumption(user: UserIdentifier): Unit =
      isolatedWorkers.foreach(_.userResourceConsumption.remove(user))

    def excludeWorker(workerIndex: Int): Unit =
      statusSystem.updateExcludedWorkersMeta(
        Seq(isolatedWorkers(workerIndex)).asJava,
        Seq.empty[WorkerInfo].asJava)

    def update(): Unit = quotaManager.updateResourceConsumption()

    def isAppAvailable(appId: String): Boolean =
      quotaManager.checkApplicationQuotaStatus(appId).isAvailable

    def appStatus(appId: String): AppQuotaStatus = quotaManager.appQuotaStatus.get(appId)

    def updateConfig(config: String): Unit = {
      writeConfig(config)
      configService.refreshCache()
    }

    def close(): Unit = {
      quotaManager.quotaChecker.shutdownNow()
      configService.shutdown()
      isolatedRpcEnv.shutdown()
      JavaUtils.deleteRecursively(configDir)
    }

    private def writeConfig(config: String): Unit =
      Files.write(configFile.toPath, config.getBytes(StandardCharsets.UTF_8))
  }

  test("test user quota state is cleared after the user disappears from the snapshot") {
    val user = UserIdentifier("tenant_01", "disappeared-user")
    clearUserConsumption()
    quotaManager.userQuotaStatus.clear()
    quotaManager.userResourceConsumptionCache.clear()

    addUserConsumption(user, ResourceConsumption(1024, 1, 1024, 1))
    quotaManager.updateResourceConsumption()
    assert(quotaManager.userQuotaStatus.containsKey(user))
    assert(quotaManager.userResourceConsumptionCache.containsKey(user))

    // Simulate a worker heartbeat whose resource-consumption snapshot no longer
    // contains this user. The stale zero-valued entry must not keep the user active.
    worker.updateThenGetUserResourceConsumption(
      new util.HashMap[UserIdentifier, ResourceConsumption]())
    assert(worker.userResourceConsumption.isEmpty)
    quotaManager.updateResourceConsumption()

    assert(!quotaManager.userQuotaStatus.containsKey(user))
    assert(!quotaManager.userResourceConsumptionCache.containsKey(user))
    clearUserConsumption()
  }

  def checkUserQuota(userIdentifier: UserIdentifier): CheckQuotaResponse = {
    quotaManager.checkUserQuotaStatus(userIdentifier)
  }

  def checkApplicationQuota(
      applicationId: String): CheckQuotaResponse = {
    quotaManager.checkApplicationQuotaStatus(applicationId)
  }

  def addUserConsumption(
      userIdentifier: UserIdentifier,
      resourceConsumption: ResourceConsumption): Unit = {
    worker.userResourceConsumption.put(userIdentifier, resourceConsumption)
    workerToResourceConsumptions.put(worker.toUniqueId, worker.userResourceConsumption)
  }

  def clearUserConsumption(): Unit = {
    val applicationSet = worker.userResourceConsumption.asScala.values.flatMap { consumption =>
      Option(consumption.subResourceConsumptions).map(_.asScala.keySet)
    }.flatten.toSet

    applicationSet.foreach(quotaManager.handleAppLost)
    worker.userResourceConsumption.clear()
  }
}

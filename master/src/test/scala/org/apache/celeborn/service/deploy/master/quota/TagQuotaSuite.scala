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

import org.apache.celeborn.CelebornFunSuite
import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.identity.UserIdentifier
import org.apache.celeborn.common.meta.{DiskInfo, DiskStatus, WorkerInfo}
import org.apache.celeborn.common.metrics.source.{ResourceConsumptionSource, Role}
import org.apache.celeborn.common.protocol.StorageInfo
import org.apache.celeborn.common.quota.ResourceConsumption
import org.apache.celeborn.common.rpc.RpcEnv
import org.apache.celeborn.common.util.Utils
import org.apache.celeborn.server.common.service.config.FsConfigServiceImpl
import org.apache.celeborn.service.deploy.master.MasterSource
import org.apache.celeborn.service.deploy.master.clustermeta.{AbstractMetaManager, SingleMasterMetaManager}
import org.apache.celeborn.service.deploy.master.tags.TagsManager

class TagQuotaSuite extends CelebornFunSuite {

  private val PROD = "env=prod"
  private val user = UserIdentifier("tenant_01", "Jerry")

  private var rpcEnv: RpcEnv = _
  private var configService: FsConfigServiceImpl = _
  private var statusSystem: AbstractMetaManager = _
  private var quotaManager: QuotaManager = _
  private var worker1: WorkerInfo = _
  private var worker2: WorkerInfo = _
  private var worker3: WorkerInfo = _

  override def beforeEach(): Unit = {
    super.beforeEach()
    setup(new CelebornConf())
  }

  override def afterEach(): Unit = {
    tearDown()
    super.afterEach()
  }

  private def setup(conf: CelebornConf): Unit = {
    conf.set(CelebornConf.DYNAMIC_CONFIG_STORE_BACKEND, "FS")
    conf.set(
      CelebornConf.DYNAMIC_CONFIG_STORE_FS_PATH.key,
      getTestResourceFile("dynamicConfig-quota-tags.yaml").getPath)
    // Only explicit updateResourceConsumption calls should run after the initial, empty check.
    conf.set(CelebornConf.MASTER_RESOURCE_CONSUMPTION_INTERVAL.key, "1h")
    conf.setIfMissing(CelebornConf.TAG_QUOTA_ENABLED, true)
    rpcEnv = RpcEnv.create("tag-quota", "rpc", "localhost", 0, conf, "master", None)
    configService = new FsConfigServiceImpl(conf)
    statusSystem = new SingleMasterMetaManager(rpcEnv, conf)
    worker1 = new WorkerInfo("host1", 111, 112, 113, 114)
    worker2 = new WorkerInfo("host2", 211, 212, 213, 214)
    worker3 = new WorkerInfo("host3", 311, 312, 313, 314)
    quotaManager = new QuotaManager(
      statusSystem,
      new MasterSource(conf),
      new ResourceConsumptionSource(conf, Role.MASTER),
      conf,
      configService,
      new TagsManager(Option(configService)))
    Seq(worker1, worker2, worker3).foreach { worker =>
      statusSystem.workersMap.put(worker.toUniqueId, worker)
      statusSystem.availableWorkers.add(worker)
    }
  }

  private def tearDown(): Unit = {
    configService.shutdown()
    rpcEnv.shutdown()
  }

  private def gb(size: Long): Long = Utils.byteStringAsBytes(s"${size}g")

  private def setUsage(worker: WorkerInfo, usedGb: Long, usableGb: Long): Unit = {
    val disk = new DiskInfo("/mnt/disk1", gb(usableGb), 0, 0, 0)
    if (usableGb == 0) disk.setStatus(DiskStatus.HIGH_DISK_USAGE)
    worker.diskInfos.put(disk.mountPoint, disk)
    worker.userResourceConsumption.put(user, ResourceConsumption(gb(usedGb), 1, 0, 0))
  }

  private def exceeded(tag: String): Boolean = {
    quotaManager.updateResourceConsumption()
    quotaManager.tagQuotaStatus.get(tag).exceed
  }

  test("threshold falls back to the default for unset or invalid tag configs") {
    assert(quotaManager.getTagDiskUtilizationThreshold(PROD) == 0.8)
    assert(quotaManager.getTagDiskUtilizationThreshold("unlimited") == 1.0)
    Seq("other", "invalid", "malformed").foreach { tag =>
      assert(quotaManager.getTagDiskUtilizationThreshold(tag) == 0.9)
    }
  }

  test("out-of-range dynamic default falls back to CelebornConf, not unlimited") {
    tearDown()
    val conf = new CelebornConf().set(CelebornConf.QUOTA_TAG_DISK_UTILIZATION_THRESHOLD, 0.7)
    conf.set(CelebornConf.DYNAMIC_CONFIG_STORE_BACKEND, "FS")
    conf.set(
      CelebornConf.DYNAMIC_CONFIG_STORE_FS_PATH.key,
      getTestResourceFile("dynamicConfig-quota-tags-invalid-default.yaml").getPath)
    conf.set(CelebornConf.MASTER_RESOURCE_CONSUMPTION_INTERVAL.key, "1h")
    conf.set(CelebornConf.TAG_QUOTA_ENABLED, true)
    rpcEnv = RpcEnv.create("tag-quota", "rpc", "localhost", 0, conf, "master", None)
    configService = new FsConfigServiceImpl(conf)
    statusSystem = new SingleMasterMetaManager(rpcEnv, conf)
    quotaManager = new QuotaManager(
      statusSystem,
      new MasterSource(conf),
      new ResourceConsumptionSource(conf, Role.MASTER),
      conf,
      configService,
      new TagsManager(Option(configService)))
    // Dynamic default is 80 (out of range); must use CelebornConf 0.7, not hardcoded 1.0.
    assert(quotaManager.getTagDiskUtilizationThreshold("other") == 0.7)
  }

  test("utilization is aggregated over the workers of the tag") {
    setUsage(worker1, usedGb = 50, usableGb = 5)
    setUsage(worker2, usedGb = 30, usableGb = 15)
    setUsage(worker3, usedGb = 10, usableGb = 90)
    assert(exceeded(PROD))
    assert(quotaManager.tagQuotaStatus.get(PROD).exceedReason ==
      "Tag storage usage reach threshold. Tag: env=prod. " +
      "DISK_UTILIZATION(80.00%) reaches threshold(80.00%). ")
    assert(!exceeded("other"))
    assert(!quotaManager.tagQuotaStatus.containsKey("unlimited"))

    // The tag recovers once it is below the threshold.
    setUsage(worker1, usedGb = 49, usableGb = 6)
    assert(!exceeded(PROD))
  }

  test("tag without shuffle data is not exceeded") {
    setUsage(worker1, usedGb = 0, usableGb = 0)
    assert(!exceeded(PROD))
  }

  test("full workers excluded from available workers still count") {
    setUsage(worker1, usedGb = 100, usableGb = 0)
    setUsage(worker2, usedGb = 0, usableGb = 10)
    statusSystem.availableWorkers.remove(worker1)
    assert(exceeded(PROD))
  }

  test("remote storage does not add capacity") {
    setUsage(worker1, usedGb = 90, usableGb = 10)
    worker1.diskInfos.put(
      "HDFS",
      new DiskInfo("HDFS", Long.MaxValue, 0, 0, 0, StorageInfo.Type.HDFS))
    assert(exceeded(PROD))
  }

  test("exceeded tag does not reject or interrupt applications") {
    setUsage(worker1, usedGb = 90, usableGb = 10)
    assert(exceeded(PROD))
    assert(quotaManager.checkUserQuotaStatus(user).isAvailable)
    assert(quotaManager.appQuotaStatus.isEmpty)
  }

  Seq(CelebornConf.TAGS_ENABLED.key, CelebornConf.TAG_QUOTA_ENABLED.key).foreach { key =>
    test(s"no tag quota when $key is false") {
      tearDown()
      setup(new CelebornConf().set(key, "false"))
      setUsage(worker1, usedGb = 90, usableGb = 10)
      quotaManager.updateResourceConsumption()
      assert(quotaManager.tagQuotaStatus.isEmpty)
    }
  }
}

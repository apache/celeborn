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

import java.util.{Map => JMap}
import java.util.concurrent.TimeUnit
import java.util.function.Predicate

import scala.collection.JavaConverters._
import scala.collection.mutable

import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.identity.UserIdentifier
import org.apache.celeborn.common.internal.Logging
import org.apache.celeborn.common.meta.WorkerInfo
import org.apache.celeborn.common.metrics.source.ResourceConsumptionSource
import org.apache.celeborn.common.metrics.source.ResourceConsumptionSource._
import org.apache.celeborn.common.protocol.message.ControlMessages.CheckQuotaResponse
import org.apache.celeborn.common.quota.{ResourceConsumption, StorageQuota}
import org.apache.celeborn.common.util.{JavaUtils, ThreadUtils, Utils}
import org.apache.celeborn.server.common.service.config.ConfigService
import org.apache.celeborn.service.deploy.master.MasterSource
import org.apache.celeborn.service.deploy.master.MasterSource.UPDATE_RESOURCE_CONSUMPTION_TIME
import org.apache.celeborn.service.deploy.master.clustermeta.AbstractMetaManager
import org.apache.celeborn.service.deploy.master.quota.QuotaStatus._
import org.apache.celeborn.service.deploy.master.tags.TagsManager

class QuotaManager(
    statusSystem: AbstractMetaManager,
    masterSource: MasterSource,
    resourceConsumptionSource: ResourceConsumptionSource,
    celebornConf: CelebornConf,
    configService: ConfigService,
    tagsManager: TagsManager) extends Logging {

  val userQuotaStatus: JMap[UserIdentifier, QuotaStatus] = JavaUtils.newConcurrentHashMap()
  val tenantQuotaStatus: JMap[String, QuotaStatus] = JavaUtils.newConcurrentHashMap()
  val tagQuotaStatus: JMap[String, QuotaStatus] = JavaUtils.newConcurrentHashMap()
  val resourceConsumptionMetricsEnabled = celebornConf.masterResourceConsumptionMetricsEnabled
  @volatile
  var clusterQuotaStatus: QuotaStatus = new QuotaStatus()
  val appQuotaStatus: JMap[String, QuotaStatus] = JavaUtils.newConcurrentHashMap()
  val userResourceConsumptionCache: JMap[UserIdentifier, ResourceConsumption] =
    JavaUtils.newConcurrentHashMap()
  private val quotaChecker =
    ThreadUtils.newDaemonSingleThreadScheduledExecutor("master-quota-checker")
  quotaChecker.scheduleWithFixedDelay(
    new Runnable {
      override def run(): Unit = {
        try {
          updateResourceConsumption()
        } catch {
          case t: Throwable => logError("Update user resource consumption failed.", t)
        }
      }
    },
    0L,
    celebornConf.masterResourceConsumptionInterval,
    TimeUnit.MILLISECONDS)

  def handleAppLost(appId: String): Unit = {
    appQuotaStatus.remove(appId)
  }

  def checkUserQuotaStatus(user: UserIdentifier): CheckQuotaResponse = {
    val tenantStatus = tenantQuotaStatus.getOrDefault(user.tenantId, QuotaStatus())
    val userStatus = userQuotaStatus.getOrDefault(user, QuotaStatus())
    if (userQuotaEnabled && userStatus.exceed) {
      logInfo(s"user $user quota exceeded, detail: ${userStatus.exceedReason}")
      CheckQuotaResponse(false, userStatus.exceedReason)
    } else if (tenantQuotaEnabled && tenantStatus.exceed) {
      logInfo(s"User $user was rejected because of tenant " +
        s"${user.tenantId} quota exceeded, detail: ${tenantStatus.exceedReason}")
      CheckQuotaResponse(false, tenantStatus.exceedReason)
    } else if (clusterQuotaEnabled && clusterQuotaStatus.exceed) {
      logInfo(s"User $user was rejected because of cluster quota exceeded, " +
        s"detail: ${clusterQuotaStatus.exceedReason}")
      CheckQuotaResponse(false, clusterQuotaStatus.exceedReason)
    } else {
      CheckQuotaResponse(true, "")
    }
  }

  def checkApplicationQuotaStatus(applicationId: String): CheckQuotaResponse = {
    val status = appQuotaStatus.getOrDefault(applicationId, QuotaStatus())
    if (status.exceed) {
      logInfo(s"application $applicationId quota exceeded, detail: ${status.exceedReason}")
    }
    CheckQuotaResponse(!status.exceed, status.exceedReason)
  }

  def getTagDiskUtilizationThreshold(tag: String): Double = {
    Option(configService)
      .map(_.getSystemConfigFromCache.getTagDiskUtilizationThreshold(tag))
      .getOrElse(celebornConf.quotaTagDiskUtilizationThreshold)
  }

  def getUserStorageQuota(user: UserIdentifier): StorageQuota = {
    Option(configService)
      .map(_.getTenantUserConfigFromCache(user.tenantId, user.name).getUserStorageQuota)
      .getOrElse(StorageQuota.DEFAULT_QUOTA)
  }

  def getTenantStorageQuota(tenantId: String): StorageQuota = {
    Option(configService)
      .map(_.getTenantConfigFromCache(tenantId).getTenantStorageQuota)
      .getOrElse(StorageQuota.DEFAULT_QUOTA)
  }

  def getClusterStorageQuota: StorageQuota = {
    Option(configService)
      .map(_.getSystemConfigFromCache.getClusterStorageQuota)
      .getOrElse(StorageQuota.DEFAULT_QUOTA)
  }

  private def interruptShuffleEnabled: Boolean = {
    Option(configService)
      .map(_.getSystemConfigFromCache.interruptShuffleEnabled())
      .getOrElse(celebornConf.quotaInterruptShuffleEnabled)
  }

  private def checkUserQuotaSpace(
      user: UserIdentifier,
      consumption: ResourceConsumption): QuotaStatus = {
    val quota = getUserStorageQuota(user)
    checkQuotaSpace(s"$USER_EXHAUSTED User: $user. ", consumption, quota)
  }

  private def checkTenantQuotaSpace(
      tenantId: String,
      consumption: ResourceConsumption): QuotaStatus = {
    val quota = getTenantStorageQuota(tenantId)
    checkQuotaSpace(s"$TENANT_EXHAUSTED Tenant: $tenantId. ", consumption, quota)
  }

  private def checkClusterQuotaSpace(consumption: ResourceConsumption): QuotaStatus = {
    checkQuotaSpace(CLUSTER_EXHAUSTED, consumption, getClusterStorageQuota)
  }

  private def checkQuotaSpace(
      reason: String,
      consumption: ResourceConsumption,
      quota: StorageQuota): QuotaStatus = {
    val checkResults = Seq(
      checkQuota(
        consumption.diskBytesWritten,
        quota.diskBytesWritten,
        "DISK_BYTES_WRITTEN",
        Utils.bytesToString),
      checkQuota(
        consumption.diskFileCount,
        quota.diskFileCount,
        "DISK_FILE_COUNT",
        _.toString),
      checkQuota(
        consumption.hdfsBytesWritten,
        quota.hdfsBytesWritten,
        "HDFS_BYTES_WRITTEN",
        Utils.bytesToString),
      checkQuota(
        consumption.hdfsFileCount,
        quota.hdfsFileCount,
        "HDFS_FILE_COUNT",
        _.toString))
    val exceed = checkResults.foldLeft(false)(_ || _._1)
    val exceedReason =
      if (exceed) {
        s"$reason ${checkResults.foldLeft("")(_ + _._2)}"
      } else {
        ""
      }
    QuotaStatus(exceed, exceedReason)
  }

  private def checkQuota(
      value: Long,
      quota: Long,
      quotaType: String,
      format: Long => String): (Boolean, String) = {
    val exceed = quota > 0 && value >= quota
    var reason = ""
    if (exceed) {
      reason = s"$quotaType(${format(value)}) exceeds quota(${format(quota)}). "
      logWarning(reason)
    }
    (exceed, reason)
  }

  private def checkConsumptionExceeded(
      used: ResourceConsumption,
      threshold: StorageQuota): Boolean = {
    used.diskBytesWritten >= threshold.diskBytesWritten ||
    used.diskFileCount >= threshold.diskFileCount ||
    used.hdfsBytesWritten >= threshold.hdfsBytesWritten ||
    used.hdfsFileCount >= threshold.hdfsFileCount
  }

  def updateResourceConsumption(): Unit = {
    masterSource.sample(UPDATE_RESOURCE_CONSUMPTION_TIME, this.getClass.getSimpleName, Map.empty) {
      val clusterQuota = getClusterStorageQuota
      var clusterResourceConsumption = ResourceConsumption(0, 0, 0, 0)
      val activeUsers = mutable.Set[UserIdentifier]()

      val tenantResourceConsumptions =
        statusSystem.availableWorkers.asScala.flatMap { workerInfo =>
          workerInfo.userResourceConsumption.asScala
        }.groupBy(_._1.tenantId).toSeq.map { case (tenantId, tenantConsumptionList) =>
          var tenantResourceConsumption = ResourceConsumption(0, 0, 0, 0)
          val userResourceConsumptions =
            tenantConsumptionList.groupBy(_._1).map {
              case (userIdentifier, userConsumptionList) =>
                activeUsers.add(userIdentifier)
                // Step 1: Compute user consumption and set quota status.
                val resourceConsumptionList = userConsumptionList.map(_._2).toSeq
                val userResourceConsumption =
                  computeUserResourceConsumption(resourceConsumptionList)

                // Step 2: Update user resource consumption metrics.
                // For extract metrics
                userResourceConsumptionCache.put(userIdentifier, userResourceConsumption)
                registerUserResourceConsumptionMetrics(userIdentifier)

                // Step 3: Expire user level exceeded app except already expired app
                clusterResourceConsumption = clusterResourceConsumption.add(userResourceConsumption)
                tenantResourceConsumption = tenantResourceConsumption.add(userResourceConsumption)
                val quotaStatus = checkUserQuotaSpace(userIdentifier, userResourceConsumption)
                userQuotaStatus.put(userIdentifier, quotaStatus)
                if (interruptShuffleEnabled && quotaStatus.exceed) {
                  val subResourceConsumptions =
                    checkUserResourceConsumption(
                      userIdentifier,
                      resourceConsumptionList,
                      userResourceConsumption)
                  (Some(subResourceConsumptions), resourceConsumptionList)
                } else {
                  (None, resourceConsumptionList)
                }
            }.toSeq

          val quotaStatus = checkTenantQuotaSpace(tenantId, tenantResourceConsumption)
          tenantQuotaStatus.put(tenantId, quotaStatus)
          // Expire tenant level exceeded app except already expired app
          if (interruptShuffleEnabled && quotaStatus.exceed) {
            val appConsumptions =
              checkTenantResourceConsumption(
                tenantId,
                userResourceConsumptions,
                tenantResourceConsumption)
            (Some(appConsumptions), tenantConsumptionList.map(_._2).toSeq)
          } else {
            (None, tenantConsumptionList.map(_._2).toSeq)
          }
        }

      // Clear expired users/tenant quota status
      clearQuotaStatus(activeUsers)

      updateTagQuotaStatus()
      // Expire cluster level exceeded app except already expired app
      clusterQuotaStatus = checkClusterQuotaSpace(clusterResourceConsumption)
      if (interruptShuffleEnabled && clusterQuotaStatus.exceed) {
        checkClusterResourceConsumption(
          tenantResourceConsumptions,
          clusterResourceConsumption,
          clusterQuota)
      }
    }
  }

  def checkUserResourceConsumption(
      userIdentifier: UserIdentifier,
      resourceConsumptionList: Seq[ResourceConsumption],
      usedResourceConsumption: ResourceConsumption): Seq[(String, ResourceConsumption)] = {
    val appConsumptions = computeSubConsumption(resourceConsumptionList).toSeq
    // Compute expired size
    val (expired, notExpired) = appConsumptions.partition { case (app, _) =>
      appQuotaStatus.containsKey(app)
    }
    val notExpiredUserConsumptions =
      expired.map(_._2).foldLeft(usedResourceConsumption)(_.subtract(_))
    expireApplication(
      notExpiredUserConsumptions,
      getUserStorageQuota(userIdentifier),
      notExpired,
      s"$USER_EXHAUSTED User: $userIdentifier. ")
    appConsumptions
  }

  def checkTenantResourceConsumption(
      tenantId: String,
      consumptions: Seq[(Option[Seq[(String, ResourceConsumption)]], Seq[ResourceConsumption])],
      usedResourceConsumption: ResourceConsumption): Seq[(String, ResourceConsumption)] = {
    val appConsumptions = consumptions.map {
      case (None, subConsumptionList) => computeSubConsumption(subConsumptionList)
      case (Some(subConsumptions), _) => subConsumptions
    }.flatMap(_.toSeq).toSeq

    // Compute nonExpired app total usage
    val (expired, notExpired) = appConsumptions.partition { case (app, _) =>
      appQuotaStatus.containsKey(app)
    }
    val notExpiredResourceConsumption =
      expired.map(_._2).foldLeft(usedResourceConsumption)(_.subtract(_))
    expireApplication(
      notExpiredResourceConsumption,
      getTenantStorageQuota(tenantId),
      notExpired,
      s"$TENANT_EXHAUSTED Tenant: $tenantId. ")
    appConsumptions
  }

  private def updateTagQuotaStatus(): Unit = {
    val limitedTags =
      if (tagQuotaEnabled) {
        tagsManager.getWorkerIdsByTag.asScala.toSeq
          .map { case (tag, workerIds) => (tag, workerIds, getTagDiskUtilizationThreshold(tag)) }
          .filter { case (_, _, threshold) => threshold < 1.0 }
      } else {
        Seq.empty
      }
    tagQuotaStatus.keySet().retainAll(limitedTags.map(_._1).toSet.asJava)

    limitedTags.foreach { case (tag, workerIds, threshold) =>
      val workers = workerIds.asScala.toSeq.flatMap(id => Option(statusSystem.workersMap.get(id)))
      tagQuotaStatus.put(tag, checkTagDiskUtilization(tag, workers, threshold))
    }
  }

  private def checkTagDiskUtilization(
      tag: String,
      workers: Seq[WorkerInfo],
      threshold: Double): QuotaStatus = {
    val usedBytes = workers.flatMap(_.userResourceConsumption.values().asScala)
      .map(_.diskBytesWritten.toDouble)
      .sum
    val usableBytes = workers.flatMap(_.diskInfos.values().asScala)
      .filter(disk => !disk.storageType.isDFS && disk.isHealthy)
      .map(_.actualUsableSpace.toDouble)
      .sum
    val utilization = if (usedBytes > 0) usedBytes / (usedBytes + usableBytes) else 0.0
    if (utilization >= threshold) {
      val reason = s"$TAG_EXHAUSTED Tag: $tag. " +
        f"DISK_UTILIZATION(${utilization * 100}%.2f%%) reaches threshold(${threshold * 100}%.2f%%). "
      logWarning(reason)
      QuotaStatus(exceed = true, reason)
    } else {
      QuotaStatus()
    }
  }

  def checkClusterResourceConsumption(
      consumptions: Seq[(Option[Seq[(String, ResourceConsumption)]], Seq[ResourceConsumption])],
      usedResourceConsumption: ResourceConsumption,
      clusterQuota: StorageQuota): Unit = {
    val appConsumptions = consumptions.map {
      case (None, subConsumptionList) => computeSubConsumption(subConsumptionList)
      case (Some(subConsumptions), _) => subConsumptions
    }.flatMap(_.toSeq).toSeq

    // Compute nonExpired app total usage
    val (expired, notExpired) = appConsumptions.partition { case (app, _) =>
      appQuotaStatus.containsKey(app)
    }
    val notExpiredClusterResourceConsumption =
      expired.map(_._2).foldLeft(usedResourceConsumption)(_.subtract(_))
    expireApplication(
      notExpiredClusterResourceConsumption,
      clusterQuota,
      notExpired,
      CLUSTER_EXHAUSTED)
  }

  private def expireApplication(
      used: ResourceConsumption,
      threshold: StorageQuota,
      appMap: Seq[(String, ResourceConsumption)],
      expireReason: String): Unit = {
    var nonExpired = used
    if (checkConsumptionExceeded(used, threshold)) {
      val sortedConsumption =
        appMap.filter(app => statusSystem.isAppInterruptShuffleEnabled(app._1))
          .sortBy(_._2)(Ordering.by((r: ResourceConsumption) =>
            (
              r.diskBytesWritten,
              r.diskFileCount,
              r.hdfsBytesWritten,
              r.hdfsFileCount)).reverse)
      for ((appId, consumption) <- sortedConsumption
        if checkConsumptionExceeded(nonExpired, threshold)) {
        val reason = s"$expireReason Used: ${consumption.simpleString}, Threshold: $threshold"
        appQuotaStatus.put(appId, QuotaStatus(exceed = true, reason))
        nonExpired = nonExpired.subtract(consumption)
      }
    }
  }

  private def computeUserResourceConsumption(
      consumptions: Seq[ResourceConsumption]): ResourceConsumption = {
    consumptions.foldRight(ResourceConsumption(0, 0, 0, 0))(_ add _)
  }

  private def computeSubConsumption(
      resourceConsumptionList: Seq[ResourceConsumption]): Map[String, ResourceConsumption] = {
    resourceConsumptionList.foldRight(Map.empty[String, ResourceConsumption]) {
      case (consumption, subConsumption) =>
        consumption.addSubResourceConsumptions(subConsumption)
    }
  }

  private def registerUserResourceConsumptionMetrics(userIdentifier: UserIdentifier): Unit = {
    if (resourceConsumptionMetricsEnabled) {
      resourceConsumptionSource.addGauge(DISK_FILE_COUNT, userIdentifier.toMap) { () =>
        Option(userResourceConsumptionCache.get(userIdentifier))
          .map(_.diskFileCount)
          .getOrElse(0L)
      }
      resourceConsumptionSource.addGauge(DISK_BYTES_WRITTEN, userIdentifier.toMap) { () =>
        Option(userResourceConsumptionCache.get(userIdentifier))
          .map(_.diskBytesWritten)
          .getOrElse(0L)
      }
      resourceConsumptionSource.addGauge(HDFS_FILE_COUNT, userIdentifier.toMap) { () =>
        Option(userResourceConsumptionCache.get(userIdentifier))
          .map(_.hdfsFileCount)
          .getOrElse(0L)
      }
      resourceConsumptionSource.addGauge(HDFS_BYTES_WRITTEN, userIdentifier.toMap) { () =>
        Option(userResourceConsumptionCache.get(userIdentifier))
          .map(_.hdfsBytesWritten)
          .getOrElse(0L)
      }
      // Register S3/OSS gauges only once the user has used that storage, so clusters without
      // S3/OSS do not double the per-user metric count.
      val consumption = userResourceConsumptionCache.get(userIdentifier)
      if (consumption != null && (consumption.s3FileCount > 0 || consumption.s3BytesWritten > 0)) {
        resourceConsumptionSource.addGauge(S3_FILE_COUNT, userIdentifier.toMap) { () =>
          Option(userResourceConsumptionCache.get(userIdentifier))
            .map(_.s3FileCount)
            .getOrElse(0L)
        }
        resourceConsumptionSource.addGauge(S3_BYTES_WRITTEN, userIdentifier.toMap) { () =>
          Option(userResourceConsumptionCache.get(userIdentifier))
            .map(_.s3BytesWritten)
            .getOrElse(0L)
        }
      }
      if (consumption != null &&
        (consumption.ossFileCount > 0 || consumption.ossBytesWritten > 0)) {
        resourceConsumptionSource.addGauge(OSS_FILE_COUNT, userIdentifier.toMap) { () =>
          Option(userResourceConsumptionCache.get(userIdentifier))
            .map(_.ossFileCount)
            .getOrElse(0L)
        }
        resourceConsumptionSource.addGauge(OSS_BYTES_WRITTEN, userIdentifier.toMap) { () =>
          Option(userResourceConsumptionCache.get(userIdentifier))
            .map(_.ossBytesWritten)
            .getOrElse(0L)
        }
      }
    }
  }

  private def clearQuotaStatus(activeUsers: mutable.Set[UserIdentifier]): Unit = {
    userResourceConsumptionCache.keySet().removeIf(new Predicate[UserIdentifier] {
      override def test(userIdentifier: UserIdentifier): Boolean =
        !activeUsers.contains(userIdentifier)
    })

    userQuotaStatus.keySet().removeIf(new Predicate[UserIdentifier] {
      override def test(userIdentifier: UserIdentifier): Boolean =
        !activeUsers.contains(userIdentifier)
    })

    tenantQuotaStatus.keySet().removeIf(new Predicate[String] {
      override def test(tenantId: String): Boolean =
        !activeUsers.exists(_.tenantId == tenantId)
    })
  }

  def clusterQuotaEnabled: Boolean = {
    Option(configService)
      .map(_.getSystemConfigFromCache.clusterQuotaEnabled())
      .getOrElse(celebornConf.clusterQuotaEnabled)
  }

  def tenantQuotaEnabled: Boolean = {
    Option(configService)
      .map(_.getSystemConfigFromCache.tenantQuotaEnabled())
      .getOrElse(celebornConf.tenantQuotaEnabled)
  }

  def tagQuotaEnabled: Boolean = {
    celebornConf.tagsEnabled && Option(configService)
      .map(_.getSystemConfigFromCache.tagQuotaEnabled())
      .getOrElse(celebornConf.tagQuotaEnabled)
  }

  def userQuotaEnabled: Boolean = {
    Option(configService)
      .map(_.getSystemConfigFromCache.userQuotaEnabled())
      .getOrElse(celebornConf.userQuotaEnabled)
  }
}

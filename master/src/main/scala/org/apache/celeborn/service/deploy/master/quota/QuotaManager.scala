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

import java.util.{HashMap => JHashMap, Map => JMap}
import java.util.concurrent.TimeUnit
import java.util.function.Predicate

import scala.collection.JavaConverters._
import scala.collection.mutable

import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.identity.UserIdentifier
import org.apache.celeborn.common.internal.Logging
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
  val appQuotaStatus: JMap[String, AppQuotaStatus] = JavaUtils.newConcurrentHashMap()
  val userResourceConsumptionCache: JMap[UserIdentifier, ResourceConsumption] =
    JavaUtils.newConcurrentHashMap()
  // Keeps a lost application from being interrupted again by an update in progress.
  private val appQuotaStatusLock = new Object
  private[quota] val quotaChecker =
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

  def handleAppLost(appId: String): Unit = appQuotaStatusLock.synchronized {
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
    Option(appQuotaStatus.get(applicationId)) match {
      case Some(status) =>
        logInfo(s"application $applicationId quota exceeded, detail: ${status.exceedReason}")
        CheckQuotaResponse(false, status.exceedReason)
      case None => CheckQuotaResponse(true, "")
    }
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
      consumption: ResourceConsumption,
      quota: StorageQuota): QuotaStatus = {
    checkQuotaSpace(s"$USER_EXHAUSTED User: $user. ", consumption, quota)
  }

  private def checkTenantQuotaSpace(
      tenantId: String,
      consumption: ResourceConsumption,
      quota: StorageQuota): QuotaStatus = {
    checkQuotaSpace(s"$TENANT_EXHAUSTED Tenant: $tenantId. ", consumption, quota)
  }

  private def checkClusterQuotaSpace(
      consumption: ResourceConsumption,
      quota: StorageQuota): QuotaStatus = {
    checkQuotaSpace(CLUSTER_EXHAUSTED, consumption, quota)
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
    val exceed = isQuotaExceeded(value, quota)
    var reason = ""
    if (exceed) {
      reason = s"$quotaType(${format(value)}) exceeds quota(${format(quota)}). "
      logWarning(reason)
    }
    (exceed, reason)
  }

  // A quota that is not positive is not enforced.
  private def isQuotaExceeded(value: Long, quota: Long): Boolean = quota > 0 && value >= quota

  private def checkConsumptionExceeded(
      used: ResourceConsumption,
      threshold: StorageQuota): Boolean = {
    isQuotaExceeded(used.diskBytesWritten, threshold.diskBytesWritten) ||
    isQuotaExceeded(used.diskFileCount, threshold.diskFileCount) ||
    isQuotaExceeded(used.hdfsBytesWritten, threshold.hdfsBytesWritten) ||
    isQuotaExceeded(used.hdfsFileCount, threshold.hdfsFileCount)
  }

  // A lost application is no longer registered, see Master.handleApplicationLost.
  private[quota] def isAppRegistered(appId: String): Boolean =
    statusSystem.applicationInfos.containsKey(appId)

  def updateResourceConsumption(): Unit = {
    masterSource.sample(UPDATE_RESOURCE_CONSUMPTION_TIME, this.getClass.getSimpleName, Map.empty) {
      // Read once, so that a config refresh can not change them in the middle of the update.
      val clusterQuota = getClusterStorageQuota
      val interruptShuffle = interruptShuffleEnabled
      val userEnabled = userQuotaEnabled
      val tenantEnabled = tenantQuotaEnabled
      val clusterEnabled = clusterQuotaEnabled
      var clusterResourceConsumption = ResourceConsumption(0, 0, 0, 0)
      val activeUsers = mutable.Set[UserIdentifier]()

      // Step 1: Compute the resource consumption and quota status of every user, tenant and the
      // cluster. Count the reports of every registered worker, including excluded, shutting down
      // and decommissioning workers that still hold shuffle files, and keep identical reports of
      // different workers apart. A worker heartbeat replaces its report in several steps under this
      // lock, so copy the reports under it to never count a partly applied one.
      val workerResourceConsumptions = statusSystem.workersMap.synchronized {
        statusSystem.workersMap.values().asScala.toVector.flatMap { workerInfo =>
          workerInfo.userResourceConsumption.asScala.toVector
        }
      }
      val tenantResourceConsumptions =
        workerResourceConsumptions.groupBy(_._1.tenantId).toSeq.map {
          case (tenantId, tenantConsumptionList) =>
            var tenantResourceConsumption = ResourceConsumption(0, 0, 0, 0)
            val userResourceConsumptions =
              tenantConsumptionList.groupBy(_._1).toSeq.map {
                case (userIdentifier, userConsumptionList) =>
                  activeUsers.add(userIdentifier)
                  val resourceConsumptionList = userConsumptionList.map(_._2).toSeq
                  val userResourceConsumption =
                    computeUserResourceConsumption(resourceConsumptionList)

                  // Update user resource consumption metrics.
                  userResourceConsumptionCache.put(userIdentifier, userResourceConsumption)
                  registerUserResourceConsumptionMetrics(userIdentifier)

                  clusterResourceConsumption =
                    clusterResourceConsumption.add(userResourceConsumption)
                  tenantResourceConsumption = tenantResourceConsumption.add(userResourceConsumption)
                  val userQuota = getUserStorageQuota(userIdentifier)
                  val quotaStatus =
                    checkUserQuotaSpace(userIdentifier, userResourceConsumption, userQuota)
                  userQuotaStatus.put(userIdentifier, quotaStatus)
                  (
                    userIdentifier,
                    quotaStatus,
                    userQuota,
                    resourceConsumptionList,
                    userResourceConsumption)
              }

            val tenantQuota = getTenantStorageQuota(tenantId)
            val quotaStatus =
              checkTenantQuotaSpace(tenantId, tenantResourceConsumption, tenantQuota)
            tenantQuotaStatus.put(tenantId, quotaStatus)
            (
              tenantId,
              quotaStatus,
              tenantQuota,
              tenantConsumptionList.map(_._2).toSeq,
              tenantResourceConsumption,
              userResourceConsumptions)
        }
      clusterQuotaStatus = checkClusterQuotaSpace(clusterResourceConsumption, clusterQuota)

      // Clear expired users/tenant quota status
      clearQuotaStatus(activeUsers)

      updateTagQuotaStatus()

      // Step 2: Stage the next application statuses. Keep the interrupted applications whose
      // quota scope is still enabled and exceeded, and release the others. Also drop applications
      // that are no longer registered, as only the leader master calls handleAppLost.
      def isQuotaScopeExceeded(scope: QuotaScope): Boolean = scope match {
        case QuotaScope.User(userIdentifier) =>
          userEnabled && userQuotaStatus.getOrDefault(userIdentifier, QuotaStatus()).exceed
        case QuotaScope.Tenant(tenantId) =>
          tenantEnabled && tenantQuotaStatus.getOrDefault(tenantId, QuotaStatus()).exceed
        case QuotaScope.Cluster => clusterEnabled && clusterQuotaStatus.exceed
      }
      val previousAppQuotaStatus = new JHashMap[String, AppQuotaStatus](appQuotaStatus)
      val nextAppQuotaStatus = new JHashMap[String, AppQuotaStatus]()
      if (interruptShuffle) {
        previousAppQuotaStatus.asScala.foreach { case (appId, status) =>
          if (isQuotaScopeExceeded(status.scope) && isAppRegistered(appId)) {
            nextAppQuotaStatus.put(appId, status)
          }
        }
      }

      // Step 3: Expire applications of the enabled and exceeded user, tenant and cluster scopes,
      // except already expired applications.
      if (interruptShuffle) {
        val appConsumptions = tenantResourceConsumptions.map {
          case (
                tenantId,
                tenantStatus,
                tenantQuota,
                tenantConsumptionList,
                tenantConsumption,
                users) =>
            val userAppConsumptions = users.map {
              case (
                    userIdentifier,
                    userStatus,
                    userQuota,
                    resourceConsumptionList,
                    userConsumption) =>
                if (userEnabled && userStatus.exceed) {
                  val subResourceConsumptions = checkUserResourceConsumption(
                    userIdentifier,
                    resourceConsumptionList,
                    userConsumption,
                    userQuota,
                    nextAppQuotaStatus)
                  (Some(subResourceConsumptions), resourceConsumptionList)
                } else {
                  (None, resourceConsumptionList)
                }
            }
            if (tenantEnabled && tenantStatus.exceed) {
              val subResourceConsumptions = checkTenantResourceConsumption(
                tenantId,
                userAppConsumptions,
                tenantConsumption,
                tenantQuota,
                nextAppQuotaStatus)
              (Some(subResourceConsumptions), tenantConsumptionList)
            } else {
              (None, tenantConsumptionList)
            }
        }
        if (clusterEnabled && clusterQuotaStatus.exceed) {
          checkClusterResourceConsumption(
            appConsumptions,
            clusterResourceConsumption,
            clusterQuota,
            nextAppQuotaStatus)
        }
      }

      // Step 4: Publish the final decision once all scopes have been evaluated, so that an
      // application heartbeat never observes an intermediate status.
      publishAppQuotaStatus(previousAppQuotaStatus, nextAppQuotaStatus, interruptShuffle)
    }
  }

  private def publishAppQuotaStatus(
      previousAppQuotaStatus: JMap[String, AppQuotaStatus],
      nextAppQuotaStatus: JMap[String, AppQuotaStatus],
      interruptShuffle: Boolean): Unit = appQuotaStatusLock.synchronized {
    nextAppQuotaStatus.asScala.foreach { case (appId, status) =>
      Option(previousAppQuotaStatus.get(appId)) match {
        case None =>
          // Do not interrupt an application that was lost during this update.
          if (isAppRegistered(appId)) {
            appQuotaStatus.put(appId, status)
          }
        case Some(previous) if previous != status =>
          // Do not bring back an application that was lost during this update.
          if (appQuotaStatus.replace(appId, previous, status)) {
            logInfo(s"Application $appId is interrupted by quota scope ${status.scope} " +
              s"instead of ${previous.scope}.")
          }
        case _ =>
      }
    }
    previousAppQuotaStatus.asScala.foreach { case (appId, previous) =>
      if (!nextAppQuotaStatus.containsKey(appId) && appQuotaStatus.remove(appId, previous)) {
        logInfo(s"Application $appId is no longer interrupted by quota, " +
          s"interruptShuffle enabled: $interruptShuffle, scope: ${previous.scope}.")
      }
    }
  }

  def checkUserResourceConsumption(
      userIdentifier: UserIdentifier,
      resourceConsumptionList: Seq[ResourceConsumption],
      usedResourceConsumption: ResourceConsumption,
      userQuota: StorageQuota,
      nextAppQuotaStatus: JMap[String, AppQuotaStatus]): Seq[(String, ResourceConsumption)] = {
    val appConsumptions = computeSubConsumption(resourceConsumptionList).toSeq
    // Compute expired size
    val (expired, notExpired) = appConsumptions.partition { case (app, _) =>
      nextAppQuotaStatus.containsKey(app)
    }
    val notExpiredUserConsumptions =
      expired.map(_._2).foldLeft(usedResourceConsumption)(_.subtract(_))
    expireApplication(
      notExpiredUserConsumptions,
      userQuota,
      notExpired,
      s"$USER_EXHAUSTED User: $userIdentifier. ",
      QuotaScope.User(userIdentifier),
      nextAppQuotaStatus)
    appConsumptions
  }

  def checkTenantResourceConsumption(
      tenantId: String,
      consumptions: Seq[(Option[Seq[(String, ResourceConsumption)]], Seq[ResourceConsumption])],
      usedResourceConsumption: ResourceConsumption,
      tenantQuota: StorageQuota,
      nextAppQuotaStatus: JMap[String, AppQuotaStatus]): Seq[(String, ResourceConsumption)] = {
    val appConsumptions = consumptions.map {
      case (None, subConsumptionList) => computeSubConsumption(subConsumptionList)
      case (Some(subConsumptions), _) => subConsumptions
    }.flatMap(_.toSeq).toSeq

    // Compute nonExpired app total usage
    val (expired, notExpired) = appConsumptions.partition { case (app, _) =>
      nextAppQuotaStatus.containsKey(app)
    }
    val notExpiredResourceConsumption =
      expired.map(_._2).foldLeft(usedResourceConsumption)(_.subtract(_))
    expireApplication(
      notExpiredResourceConsumption,
      tenantQuota,
      notExpired,
      s"$TENANT_EXHAUSTED Tenant: $tenantId. ",
      QuotaScope.Tenant(tenantId),
      nextAppQuotaStatus)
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
      // Heartbeat paths update diskInfos and userResourceConsumption under workersMap.
      // Snapshot both under the same lock so utilization is not computed from a torn update.
      val (usedBytes, usableBytes) = statusSystem.workersMap.synchronized {
        val workers = workerIds.asScala.toSeq.flatMap(id => Option(statusSystem.workersMap.get(id)))
        val used = workers.flatMap(_.userResourceConsumption.values().asScala)
          .map(_.diskBytesWritten.toDouble)
          .sum
        val usable = workers.flatMap(_.diskInfos.values().asScala)
          .filter(disk => !disk.storageType.isDFS && disk.isHealthy)
          .map(_.actualUsableSpace.toDouble)
          .sum
        (used, usable)
      }
      tagQuotaStatus.put(tag, checkTagDiskUtilization(tag, usedBytes, usableBytes, threshold))
    }
  }

  private def checkTagDiskUtilization(
      tag: String,
      usedBytes: Double,
      usableBytes: Double,
      threshold: Double): QuotaStatus = {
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
      clusterQuota: StorageQuota,
      nextAppQuotaStatus: JMap[String, AppQuotaStatus]): Unit = {
    val appConsumptions = consumptions.map {
      case (None, subConsumptionList) => computeSubConsumption(subConsumptionList)
      case (Some(subConsumptions), _) => subConsumptions
    }.flatMap(_.toSeq).toSeq

    // Compute nonExpired app total usage
    val (expired, notExpired) = appConsumptions.partition { case (app, _) =>
      nextAppQuotaStatus.containsKey(app)
    }
    val notExpiredClusterResourceConsumption =
      expired.map(_._2).foldLeft(usedResourceConsumption)(_.subtract(_))
    expireApplication(
      notExpiredClusterResourceConsumption,
      clusterQuota,
      notExpired,
      CLUSTER_EXHAUSTED,
      QuotaScope.Cluster,
      nextAppQuotaStatus)
  }

  private def expireApplication(
      used: ResourceConsumption,
      threshold: StorageQuota,
      appMap: Seq[(String, ResourceConsumption)],
      expireReason: String,
      scope: QuotaScope,
      nextAppQuotaStatus: JMap[String, AppQuotaStatus]): Unit = {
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
        nextAppQuotaStatus.put(appId, AppQuotaStatus(reason, scope))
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

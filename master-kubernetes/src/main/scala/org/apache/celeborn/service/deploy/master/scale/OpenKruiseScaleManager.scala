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

package org.apache.celeborn.service.deploy.master.scale

import java.util.UUID

import scala.collection.JavaConverters._
import scala.util.control.NonFatal

import com.fasterxml.jackson.databind.node.{JsonNodeFactory, ObjectNode}
import io.fabric8.kubernetes.api.model.{GenericKubernetesResource, GenericKubernetesResourceBuilder}
import io.fabric8.kubernetes.client.{Config, ConfigBuilder, KubernetesClient, KubernetesClientBuilder, KubernetesClientException}
import io.fabric8.kubernetes.client.dsl.Resource
import io.fabric8.kubernetes.client.dsl.base.{PatchContext, PatchType, ResourceDefinitionContext}
import io.fabric8.kubernetes.client.okhttp.OkHttpClientFactory
import okhttp3.OkHttpClient

import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.metrics.WorkerStats

class OpenKruiseScaleManager(conf: CelebornConf) extends BaseK8sScaleManager(conf) {
  import PendingScaleOutcome._
  import ScaleSubmitResult._

  private val namespace = conf.get(CelebornConf.SCALE_KUBERNETES_NAMESPACE)
  private val statefulSetName = conf.get(CelebornConf.SCALE_KUBERNETES_WORKER_STATEFULSET).get
  private val clientLock = new Object
  private var initializedClient = Option.empty[KubernetesClient]
  private var clientStopped = false
  private lazy val calculator = new SpecWorkerCntCalculator(conf, configService)

  protected def createClient(): KubernetesClient =
    OpenKruiseScaleManager.createClient(new ConfigBuilder().build())

  override protected def calculateScaleTarget(
      registeredWorkerCnt: Int,
      specWorkerCnt: Int,
      workerStats: Seq[WorkerStats],
      exclWorkerCnt: Int,
      unaccountedExclWorkerCnt: Int): ScaleTarget = {
    val result = calculator.cal(SpecWorkerCntCalculator.Input(
      registeredWorkerCnt,
      specWorkerCnt,
      workerStats,
      exclWorkerCnt,
      unaccountedExclWorkerCnt))
    ScaleTarget(result.targetSpecWorkerCnt, result.accountedExclWorkerCnt)
  }

  private lazy val statefulSet: Resource[GenericKubernetesResource] =
    getClient().genericKubernetesResources(OpenKruiseScaleManager.resourceDefinition)
      .inNamespace(namespace)
      .resource(new GenericKubernetesResourceBuilder()
        .withApiVersion("apps.kruise.io/v1beta1")
        .withKind("StatefulSet")
        .withNewMetadata()
        .withName(statefulSetName)
        .withNamespace(namespace)
        .endMetadata()
        .build())

  override protected def getCurrentClusterInfo(): ClusterInfo = readClusterInfo(statefulSet.get())

  override protected def submitScaleOperation(
      operation: ScaleOperation,
      cluster: ClusterInfo): ScaleSubmitResult = {
    try {
      val payload = conditionalPatch(cluster.workloadUid, cluster.platformVersion)
      val spec = payload.putObject("spec").put("replicas", operation.specWorkerCnt)
      val reserved = spec.putArray("reserveOrdinals")
      operation.reservedWorkerIndices.foreach(index => reserved.add(index))
      val updated = patch(payload)
      val current = readClusterInfo(updated)
      if (current.workloadUid != cluster.workloadUid || !current.matchesSpec(operation)) {
        throw new IllegalStateException(
          "The StatefulSet response did not contain the requested worker spec")
      }
      val generation = Option(updated.getMetadata.getGeneration).filter(_ > 0).getOrElse {
        throw new IllegalStateException("The StatefulSet response did not contain a generation")
      }
      Accepted(generation.toString)
    } catch {
      case e: KubernetesClientException
          if OpenKruiseScaleManager.rejectedPatchCodes.contains(
            e.getCode) =>
        Rejected(e.getMessage)
      case NonFatal(e) => Uncertain(e)
    }
  }

  override protected def reconcileScaleOperation(
      operation: ScaleOperation,
      workloadUid: String,
      platformVersion: String,
      operationId: Option[String],
      current: ClusterInfo): PendingScaleOutcome = {
    if (current.workloadUid != workloadUid) {
      Terminated
    } else if (operationId.isEmpty && current.platformVersion == platformVersion) {
      Retryable
    } else if (!current.isInRunningStatus ||
      operationId.exists(id => !current.observedGeneration.exists(_ >= id.toLong))) {
      InProgress
    } else if (current.matchesSpec(operation)) {
      Succeeded
    } else {
      Terminated
    }
  }

  override protected def cancelUnconfirmedScaleOperation(
      operation: ScaleOperation,
      workloadUid: String,
      platformVersion: String,
      current: ClusterInfo): Boolean = {
    if (current.workloadUid != workloadUid || current.platformVersion != platformVersion) {
      return true
    }
    try {
      val payload = conditionalPatch(workloadUid, platformVersion)
      payload.withObject("/metadata").putObject("annotations")
        .put("celeborn.apache.org/scale-fence", UUID.randomUUID().toString)
      val updated = readClusterInfo(patch(payload))
      updated.workloadUid == workloadUid && updated.platformVersion != platformVersion &&
      updated.specWorkerCnt == current.specWorkerCnt &&
      updated.reservedWorkerIndices.toSet == current.reservedWorkerIndices.toSet
    } catch {
      case NonFatal(e) =>
        logWarning(s"Could not fence OpenKruise StatefulSet $namespace/$statefulSetName", e)
        false
    }
  }

  private def readClusterInfo(resource: GenericKubernetesResource): ClusterInfo = {
    require(resource != null, s"OpenKruise StatefulSet $namespace/$statefulSetName was not found")
    require(
      Option(resource.get[Number]("spec", "ordinals", "start")).forall(_.doubleValue() == 0),
      s"OpenKruise StatefulSet $namespace/$statefulSetName requires spec.ordinals.start to be 0")
    val metadata = resource.getMetadata
    val uid = metadata.getUid
    val version = metadata.getResourceVersion
    require(
      version != null && version.nonEmpty,
      s"OpenKruise StatefulSet $namespace/$statefulSetName requires a resource version")
    val specWorkerCnt = resource.get[Number]("spec", "replicas").intValue()
    val reservedWorkerIndices = resource.get[AnyRef]("spec", "reserveOrdinals") match {
      case null => Vector.empty
      case ordinals: java.util.List[_] =>
        ordinals.asScala.iterator.flatMap(parseReservedOrdinal).toSet.toVector.sorted
      case value =>
        throw new IllegalArgumentException(s"Invalid spec.reserveOrdinals array: $value")
    }
    val observedGeneration =
      Option(resource.get[Number]("status", "observedGeneration")).map(_.longValue())
    val running = Option(metadata.getGeneration).exists { generation =>
      observedGeneration.exists(_ >= generation.longValue())
    } && Option(resource.get[Number]("status", "replicas")).exists(_.intValue() == specWorkerCnt)
    ClusterInfo(specWorkerCnt, reservedWorkerIndices, running, uid, version, observedGeneration)
  }

  private def parseReservedOrdinal(value: Any): Iterator[Int] = {
    def invalid(): Nothing =
      throw new IllegalArgumentException(s"Invalid spec.reserveOrdinals entry: $value")

    def parseIndex(text: String): Int =
      try {
        text.toInt
      } catch {
        case _: NumberFormatException => invalid()
      }

    value match {
      case number: Number =>
        val index =
          try {
            BigDecimal(number.toString).toIntExact
          } catch {
            case _: NumberFormatException | _: ArithmeticException => invalid()
          }
        if (index < 0) invalid()
        Iterator.single(index)
      case OpenKruiseScaleManager.ordinalOrRange(start, end) =>
        val first = parseIndex(start)
        val last = Option(end).fold(first)(parseIndex)
        if (first > last || last.toLong - first >= Int.MaxValue) invalid()
        (first to last).iterator
      case _ => invalid()
    }
  }

  private def conditionalPatch(workloadUid: String, platformVersion: String): ObjectNode = {
    val payload = JsonNodeFactory.instance.objectNode()
    payload.putObject("metadata").put("uid", workloadUid).put("resourceVersion", platformVersion)
    payload
  }

  private def patch(payload: ObjectNode): GenericKubernetesResource =
    statefulSet.patch(PatchContext.of(PatchType.JSON_MERGE), payload.toString)

  private def getClient(): KubernetesClient = clientLock.synchronized {
    if (clientStopped) {
      throw new IllegalStateException("OpenKruiseScaleManager has been stopped")
    }
    initializedClient.getOrElse {
      val client = createClient()
      initializedClient = Some(client)
      client
    }
  }

  override def stop(): Unit = {
    super.stop()
    val toClose = clientLock.synchronized {
      clientStopped = true
      val current = initializedClient
      initializedClient = None
      current
    }
    toClose.foreach(_.close())
  }
}

object OpenKruiseScaleManager {
  private val rejectedPatchCodes = Set(400, 401, 403, 404, 405, 409, 410, 413, 415, 422)
  private val ordinalOrRange = "([0-9]+)(?:-([0-9]+))?".r

  private val resourceDefinition = new ResourceDefinitionContext.Builder()
    .withGroup("apps.kruise.io")
    .withVersion("v1beta1")
    .withPlural("statefulsets")
    .withKind("StatefulSet")
    .withNamespaced(true)
    .build()
  private val httpClientFactory = new OkHttpClientFactory {
    override protected def additionalConfig(builder: OkHttpClient.Builder): Unit = {
      builder.retryOnConnectionFailure(false)
      builder.addNetworkInterceptor { chain =>
        val request = chain.request()
        val response = chain.proceed(request)
        if (request.method() == "PATCH" && response.code() == 503) {
          response.newBuilder().removeHeader("Retry-After").build()
        } else {
          response
        }
      }
    }
  }

  private[scale] def createClient(config: Config): KubernetesClient =
    new KubernetesClientBuilder()
      .withConfig(new ConfigBuilder(config).withRequestRetryBackoffLimit(0).build())
      .withHttpClientFactory(httpClientFactory)
      .build()
}

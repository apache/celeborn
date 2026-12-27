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

package org.apache.spark.shuffle.celeborn.ui

import java.lang.invoke.{MethodHandle, MethodHandles, MethodType}
import java.util

import scala.language.existentials
import scala.xml.Node

import org.apache.spark.SparkConf
import org.apache.spark.internal.config.SECRET_REDACTION_PATTERN
import org.apache.spark.shuffle.celeborn.ui.SparkServletBridge.HttpServletRequest
import org.apache.spark.ui.SparkUITab
import org.apache.spark.util.Utils

/**
 * Runtime bridge for Spark UI internal methods whose JVM signatures differ across minor
 * Spark releases, letting a jar compiled on one minor link and behave identically on
 * others.
 */
private[celeborn] object SparkUiCompat {

  // Resolve an exact descriptor at runtime: headerSparkPage has 7 params on 3/4.0/4.1 and 8
  // on 4.2, plus collection.Seq vs immutable.Seq return type by Scala binary version. Use
  // findStatic rather than reflection or DynMethods (which calls Class.getMethod):
  // reflection resolves methods in bulk and fails with NoClassDefFoundError on UIUtils
  // methods referencing JAX-RS 3 types absent under JAX-RS 2.1.6. findStatic resolves only
  // our single MethodType. Try() skips misses.
  private[celeborn] lazy val headerSparkPageHandle: (MethodHandle, Int) = {
    val cls = Class.forName("org.apache.spark.ui.UIUtils")
    val cl = cls.getClassLoader
    val servletTypes = Seq(
      scala.util.Try(Class.forName("jakarta.servlet.http.HttpServletRequest", false, cl)).toOption,
      scala.util.Try(
        Class.forName("javax.servlet.http.HttpServletRequest", false, cl)).toOption).flatten
    val returnTypes = Seq(
      classOf[scala.collection.immutable.Seq[_]],
      classOf[scala.collection.Seq[_]])

    val candidates = for {
      retType <- returnTypes
      servletType <- servletTypes
      arity <- Seq(8, 7)
      paramTypes = buildParamTypes(servletType, arity)
    } yield (retType, paramTypes, arity)

    candidates.view.flatMap { case (retType, params, arity) =>
      scala.util.Try(
        MethodHandles.publicLookup().findStatic(
          cls,
          "headerSparkPage",
          MethodType.methodType(retType, params)))
        .map(mh => (mh, arity))
        .toOption
    }.headOption.getOrElse {
      throw new IllegalStateException(
        "Unsupported Spark version: UIUtils.headerSparkPage with 7 or 8 parameters not found")
    }
  }

  private def buildParamTypes(servletType: Class[_], arity: Int): java.util.List[Class[_]] = {
    val list = new java.util.ArrayList[Class[_]](10)
    list.add(servletType)
    list.add(classOf[String])
    list.add(classOf[scala.Function0[_]])
    list.add(classOf[org.apache.spark.ui.SparkUITab])
    list.add(classOf[scala.Option[_]])
    list.add(java.lang.Boolean.TYPE)
    list.add(java.lang.Boolean.TYPE)
    if (arity == 8) list.add(java.lang.Boolean.TYPE)
    list
  }

  def headerSparkPage(
      request: HttpServletRequest,
      title: String,
      content: => Seq[Node],
      activeTab: SparkUITab): Seq[Node] = {
    val (handle, arity) = headerSparkPageHandle
    val fn: scala.Function0[Seq[Node]] = () => content
    // Match Spark's $default$ values: None, false, false (plus false for 4.2's 8th param).
    val baseArgs = Seq[AnyRef](
      request,
      title,
      fn,
      activeTab,
      scala.Option.empty[String],
      java.lang.Boolean.FALSE,
      java.lang.Boolean.FALSE)
    val args = if (arity == 8) baseArgs :+ java.lang.Boolean.FALSE else baseArgs
    handle.invokeWithArguments(util.Arrays.asList(args: _*)).asInstanceOf[Seq[Node]]
  }

  // redact(SparkConf, Seq) changed its first parameter to ReadOnlySparkConf in Spark 4.1,
  // breaking linkage with 4.0. redact(Option[Regex], Seq) keeps a stable JVM descriptor on
  // Spark 3 (2.12) and Spark 4 runtimes, and its Some branch calls the same private
  // redact(Regex, Seq) with the conf's regex, giving identical results. Callers pass
  // collection.Seq; a List argument also compiles against Scala 2.13 Spark jars where this
  // overload takes immutable.Seq.
  def redact(
      conf: SparkConf,
      kvs: scala.collection.Seq[(String, String)]): scala.collection.Seq[(String, String)] = {
    val regex: scala.Option[scala.util.matching.Regex] =
      Some(conf.get(SECRET_REDACTION_PATTERN))
    Utils.redact(regex, kvs.toList)
  }
}

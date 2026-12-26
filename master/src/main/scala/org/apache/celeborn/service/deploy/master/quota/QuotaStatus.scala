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

import org.apache.celeborn.common.identity.UserIdentifier
import org.apache.celeborn.service.deploy.master.quota.QuotaStatus._

case class QuotaStatus(exceed: Boolean = false, exceedReason: String = NORMAL)

/**
 * The status of an application that is interrupted by quota.
 *
 * @param scope the quota scope whose breach interrupted the application, which is released once
 *              that scope is no longer exceeded.
 */
case class AppQuotaStatus(exceedReason: String, scope: QuotaScope)

sealed trait QuotaScope

object QuotaScope {
  case class User(userIdentifier: UserIdentifier) extends QuotaScope
  case class Tenant(tenantId: String) extends QuotaScope
  case object Cluster extends QuotaScope
}

object QuotaStatus {
  val NORMAL: String = ""
  val CLUSTER_EXHAUSTED: String =
    "Cluster storage usage reach threshold."
  val TENANT_EXHAUSTED: String =
    "Tenant storage usage reach threshold."
  val USER_EXHAUSTED: String =
    "User storage usage reach threshold."
  val TAG_EXHAUSTED: String =
    "Tag storage usage reach threshold."
}

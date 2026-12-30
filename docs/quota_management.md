---
license: |
  Licensed to the Apache Software Foundation (ASF) under one or more
  contributor license agreements.  See the NOTICE file distributed with
  this work for additional information regarding copyright ownership.
  The ASF licenses this file to You under the Apache License, Version 2.0
  (the "License"); you may not use this file except in compliance with
  the License.  You may obtain a copy of the License at

      https://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
---

Quota Management
===

Celeborn offers administrators flexibility by allowing them to set quotas for individual users
and providing a system-level default quota for users without a specific named quota.
This feature ensures control and customization in managing system quotas.

When `celeborn.quota.enabled` is set to true, the `Master` enforces quota limits using the `QuotaManager`.
Similarly, if this setting is enabled on the client side, the `LifecycleManager` will ask the `Master` to
verify whether the current user has sufficient quota before shuffle registration.
Should there be insufficient quota, the `LifecycleManager` will revert to using Spark's default shuffle service.

## Quota Indicators

Celeborn supports fine-grained quota management, including four indicators:

- `celeborn.quota.tenant.diskBytesWritten`: Maximum allowed size of disk write files, of which default value `Long.MAX_VALUE`.
- `celeborn.quota.tenant.diskFileCount`: Maximum allowed number of disk write files, of which default value is `Long.MAX_VALUE`.
- `celeborn.quota.tenant.hdfsBytesWritten`: Maximum allowed size of HDFS write files, of which default value `Long.MAX_VALUE`.
- `celeborn.quota.tenant.hdfsFileCount`: Maximum allowed number of HDFS write files, of which default value is `Long.MAX_VALUE`.

## Worker Tag Quota

Besides cluster, tenant and user quotas, a quota can be set on a [worker tag](worker_tags.md). It tracks
the local disk utilization of the workers that have the tag, regardless of which users write to them:

```
utilization = shuffle bytes on local disks / (shuffle bytes on local disks + usable space on healthy local disks)
```

The sums cover all registered workers with the tag, including workers that are excluded because their disks
are full. Usable space already accounts for the configured disk capacity and reserved space.

Worker tag quotas take effect only when both of the following are enabled:

- `celeborn.tags.enabled` (default `true`): Must be `true` so that worker tags are active. See [worker tags](worker_tags.md).
- `celeborn.quota.tag.enabled` (default `false`): Whether to enable worker tag-level quota. Only takes effect when `celeborn.tags.enabled` is `true`.

Without both set to `true`, threshold configs alone leave tag quota checks disabled.

- `celeborn.quota.tag.diskUtilizationThreshold`: Default threshold for every tag, in (0, 1]. The default value `1.0` means no limit.
- `celeborn.quota.tag.<tag>.diskUtilizationThreshold`: Threshold for a single tag, which overrides the default.

The threshold configs are system level dynamic configurations. For example, to enable tag quotas, set the
threshold of all tags to 90% and `env=production` to 80%:

```yaml
-  level: SYSTEM
   config:
     celeborn.quota.tag.enabled: true
     celeborn.quota.tag.diskUtilizationThreshold: 0.9
     celeborn.quota.tag.env=production.diskUtilizationThreshold: 0.8
   tags:
     env=production:
       - 'host1:1111:1112:1113:1114'
       - 'host2:2221:2222:2223:2224'
```

`celeborn.tags.enabled` already defaults to `true`, so change it in the Master static configuration only if
worker tags were explicitly disabled. Following only the YAML thresholds above, without
`celeborn.quota.tag.enabled=true`, silently leaves tag quota checks disabled.

When the utilization of a tag reaches its threshold, the `Master` marks the quota of the tag as exceeded and
logs a warning. It does not reject or interrupt applications yet.

## User Identifier

The `LifecycleManager` will request the `Master` to check the quota for the current user defined by user setting.
Users can set `celeborn.quota.identity.provider` to choose an identity provider.
Celeborn support the following types at present:

- `org.apache.celeborn.common.identity.HadoopBasedIdentityProvider`: The username will be obtained by `UserGroupInformation.getUserName()`, tenant id will be default.
- `org.apache.celeborn.common.identity.DefaultIdentityProvider`: The username and tenant id are default values or user-specific values set by `celeborn.quota.identity.user-specific.tenant` and `celeborn.quota.identity.user-specific.userName`.

By default, Celeborn uses `org.apache.celeborn.common.identity.DefaultIdentityProvider`.
Users can also implement their own identity provider by inheriting the `org.apache.celeborn.common.identity.IdentityProvider` interface.

## QuotaManager

`QuotaManager` supports to check whether quota is available and manage quota configurations for `Master`.
`QuotaManager` uses the [dynamic config service](../developers/configuration#dynamic-configuration) to store quota settings.
For example, there are some quota configurations as follows:

The quota for user `tenant_01.Jerry` is

- diskBytesWritten: 100G
- diskFileCount: 10000
- hdfsBytesWritten: 10G
- hdfsFileCount: Long.MAX_VALUE

The quota for tenant id `tenant_01` is

- diskBytesWritten: 10G
- diskFileCount: 1000
- hdfsBytesWritten: 10G
- hdfsFileCount: Long.MAX_VALUE

The quota for `system default` is

- diskBytesWritten: 1G
- diskFileCount: 100
- hdfsBytesWritten: 1G
- hdfsFileCount: Long.MAX_VALUE

The user and tenant quotas are checked independently. In this example, the tenant's 10G disk
quota can be reached before Jerry's 100G user quota.

### FileSystem Store Backend

This backend reads [quota](#quota-indicators) settings from a user-specified dynamic config file.
For more information on using the database store backend, refer to [filesystem config service](../developers/configuration#filesystem-config-service).
Here's an example quota setting YAML file of above quota examples:

```yaml
-  level: SYSTEM
   config:
     celeborn.quota.tenant.diskBytesWritten: 1G
     celeborn.quota.tenant.diskFileCount: 100
     celeborn.quota.tenant.hdfsBytesWritten: 1G

-  tenantId: tenant_01
   level: TENANT
   config:
     celeborn.quota.tenant.diskBytesWritten: 10G
     celeborn.quota.tenant.diskFileCount: 1000
     celeborn.quota.tenant.hdfsBytesWritten: 10G
   users:
     - name: Jerry
       config:
         celeborn.quota.user.diskBytesWritten: 100G
         celeborn.quota.user.diskFileCount: 10000
         celeborn.quota.user.hdfsBytesWritten: 10G
```

### Database Store Backend

This backend reads [quota](#quota-indicators) settings from a user-specified database.
For more information on using the database store backend, refer to [database config service](../developers/configuration#database-config-service).
Here's an example quota setting sql of above quota examples:
```sql
# SYSTEM level configuration
INSERT INTO `celeborn_cluster_system_config` ( `id`, `cluster_id`, `config_key`, `config_value`, `type`, `gmt_create`, `gmt_modify` )
VALUES
    ( 1, 1, 'celeborn.quota.tenant.diskBytesWritten', '1G', 'QUOTA', '2024-02-27 22:08:30', '2024-02-27 22:08:30' ),
    ( 2, 1, 'celeborn.quota.tenant.diskFileCount', '100', 'QUOTA', '2024-02-27 22:08:30', '2024-02-27 22:08:30' ),
    ( 3, 1, 'celeborn.quota.tenant.hdfsBytesWritten', '1G', 'QUOTA', '2024-02-27 22:08:30', '2024-02-27 22:08:30' );

# TENANT/TENANT_USER level configuration
INSERT INTO `celeborn_cluster_tenant_config` ( `id`, `cluster_id`, `tenant_id`, `level`, `name`, `config_key`, `config_value`, `type`, `gmt_create`, `gmt_modify` )
VALUES
    ( 1, 1, 'tenant_01', 'TENANT', '', 'celeborn.quota.tenant.diskBytesWritten', '10G', 'master', '2024-02-27 22:08:30', '2024-02-27 22:08:30' ),
    ( 2, 1, 'tenant_01', 'TENANT', '', 'celeborn.quota.tenant.diskFileCount', '1000', 'master', '2024-02-27 22:08:30', '2024-02-27 22:08:30' ),
    ( 3, 1, 'tenant_01', 'TENANT', '', 'celeborn.quota.tenant.hdfsBytesWritten', '10G', 'master', '2024-02-27 22:08:30', '2024-02-27 22:08:30' ),
    ( 4, 1, 'tenant_01', 'TENANT_USER', 'Jerry', 'celeborn.quota.user.diskBytesWritten', '100G', 'master', '2024-02-27 22:08:30', '2024-02-27 22:08:30' ),
    ( 5, 1, 'tenant_01', 'TENANT_USER', 'Jerry', 'celeborn.quota.user.diskFileCount', '10000', 'master', '2024-02-27 22:08:30', '2024-02-27 22:08:30' ),
    ( 6, 1, 'tenant_01', 'TENANT_USER', 'Jerry', 'celeborn.quota.user.hdfsBytesWritten', '10G', 'master', '2024-02-27 22:08:30', '2024-02-27 22:08:30' );
```

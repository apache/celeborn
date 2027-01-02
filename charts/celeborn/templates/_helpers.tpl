{{/*
Licensed to the Apache Software Foundation (ASF) under one or more
contributor license agreements.  See the NOTICE file distributed with
this work for additional information regarding copyright ownership.
The ASF licenses this file to You under the Apache License, Version 2.0
(the "License"); you may not use this file except in compliance with
the License.  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/}}

{{/*
Expand the name of the chart.
*/}}
{{- define "celeborn.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
We truncate at 63 chars because some Kubernetes name fields are limited to this (by the DNS naming spec).
If release name contains chart name it will be used as a full name.
*/}}
{{- define "celeborn.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{/*
Create chart name and version as used by the chart label.
*/}}
{{- define "celeborn.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels
*/}}
{{- define "celeborn.labels" -}}
helm.sh/chart: {{ include "celeborn.chart" . }}
{{ include "celeborn.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Selector labels
*/}}
{{- define "celeborn.selectorLabels" -}}
app.kubernetes.io/name: {{ include "celeborn.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/* Create the name of the service account to use. */}}
{{- define "celeborn.serviceAccount.name" -}}
{{- if .Values.serviceAccount.create }}
{{- .Values.serviceAccount.name | default (include "celeborn.fullname" .) }}
{{- else }}
{{- .Values.serviceAccount.name | default "default" }}
{{- end }}
{{- end }}

{{/* Create the name of the role to use. */}}
{{- define "celeborn.role.name" -}}
{{- if .Values.rbac.create }}
{{- .Values.rbac.roleName | default (include "celeborn.fullname" .) }}
{{- else }}
{{- .Values.rbac.roleName | default "default" }}
{{- end }}
{{- end }}

{{/*
Create the name of the roleBinding to use
*/}}
{{- define "celeborn.roleBinding.name" -}}
{{- if .Values.rbac.create }}
{{- .Values.rbac.roleBindingName | default (include "celeborn.fullname" .) }}
{{- else }}
{{- .Values.rbac.roleBindingName | default "default" }}
{{- end }}
{{- end }}

{{/* Create the name of configmap to use. */}}
{{- define "celeborn.configMap.name" -}}
{{ include "celeborn.fullname" . }}-conf
{{- end -}}

{{/* Checksum of the Celeborn ConfigMap for rollout triggers. */}}
{{- define "celeborn.configChecksum" -}}
{{ include (print .Template.BasePath "/configmap.yaml") . | sha256sum }}
{{- end -}}

{{/*
Create the name of the celeborn image to use
*/}}
{{- define "celeborn.image" -}}
{{- $imageRegistry := .Values.image.registry | default "docker.io" }}
{{- $imageRepository := .Values.image.repository | default "apache/celeborn" }}
{{- $imageTag := .Values.image.tag | default .Chart.AppVersion }}
{{- printf "%s/%s:%s" $imageRegistry $imageRepository $imageTag }}
{{- end }}

{{/*
Budget of a PodDisruptionBudget, from a `master.podDisruptionBudget` or
`worker.podDisruptionBudget` value: `minAvailable` when it is set, `maxUnavailable` otherwise,
and `maxUnavailable: 1` when neither is.
*/}}
{{- define "celeborn.podDisruptionBudget.budget" -}}
{{- if and (not (kindIs "invalid" .minAvailable)) (ne (toString .minAvailable) "") -}}
minAvailable: {{ .minAvailable }}
{{- else if and (not (kindIs "invalid" .maxUnavailable)) (ne (toString .maxUnavailable) "") -}}
maxUnavailable: {{ .maxUnavailable }}
{{- else -}}
maxUnavailable: 1
{{- end -}}
{{- end -}}

{{/*
Add a storage type to celeborn.storage.availableTypes in the Celeborn configuration dict "conf",
unless it is already there. celeborn.storage.activeTypes is the deprecated name of the key.
*/}}
{{- define "celeborn.storage.addAvailableType" -}}
{{- $conf := .conf }}
{{- $configured := index $conf "celeborn.storage.availableTypes" | default (index $conf "celeborn.storage.activeTypes") | default "HDD" }}
{{- $types := list }}
{{- range splitList "," ($configured | toString) }}
{{- $types = append $types (. | trim | upper) }}
{{- end }}
{{- if not (has .type $types) }}
{{- $types = append $types .type }}
{{- end }}
{{- $_ := set $conf "celeborn.storage.availableTypes" (join "," $types) }}
{{- end }}

{{/*
Add the ADLS Gen2 settings to the Celeborn configuration dict "conf" when "adls.enabled" is true.
ADLS Gen2 goes through the Hadoop ABFS connector, so it is the HDFS storage type with an abfss:// dir.
Authentication is a managed identity or an account key kept in a Hadoop credential provider, never
an account key in the configuration.
*/}}
{{- define "celeborn.adls.conf" -}}
{{- $conf := .conf }}
{{- $adls := .adls | default dict }}
{{- if $adls.enabled }}
{{- $dir := required "adls.dir is required when adls.enabled is true" $adls.dir }}
{{- $dirPattern := "^abfss?://[a-z0-9][a-z0-9-]{1,61}[a-z0-9]@[a-z0-9]{3,24}(\\.dfs\\.core\\.([a-z0-9]([a-z0-9-]*[a-z0-9])?\\.)+[a-z]{2,}|\\.z([1-9]|[1-4][0-9]|50)\\.dfs\\.storage\\.azure\\.net)(/.*)?$" }}
{{- $container := regexReplaceAll "^abfss?://([^@]+)@.*$" $dir "${1}" }}
{{- if or (not (regexMatch $dirPattern $dir)) (contains "--" $container) }}
{{- fail (printf "adls.dir %q must be a valid ADLS Gen2 dfs URI like abfss://<container>@<account>.dfs.core.windows.net/<path> or abfss://<container>@<account>.z<N>.dfs.storage.azure.net/<path>" $dir) }}
{{- end }}
{{- range $key, $_ := $conf }}
{{- if or (eq $key "celeborn.hadoop.fs.azure.account.key") (hasPrefix "celeborn.hadoop.fs.azure.account.key." $key) }}
{{- fail (printf "%s puts an account key in the configuration; use adls.auth.type=credentialProvider instead" $key) }}
{{- end }}
{{- end }}
{{- $existingHdfsDir := index $conf "celeborn.storage.hdfs.dir" | default "" | toString | trim }}
{{- if and $existingHdfsDir (ne $existingHdfsDir $dir) }}
{{- fail (printf "celeborn.storage.hdfs.dir is already set to %q, which conflicts with adls.dir %q; ADLS Gen2 shares the HDFS storage tier, so switch on an idle cluster after removing or updating celeborn.storage.hdfs.dir" $existingHdfsDir $dir) }}
{{- end }}
{{- $host := regexReplaceAll "^abfss?://[^@]+@([^/]+).*$" $dir "${1}" }}
{{- $auth := $adls.auth | default dict }}
{{- $authType := $auth.type | default "managedIdentity" }}
{{- if eq $authType "managedIdentity" }}
{{- $msi := $auth.managedIdentity | default dict }}
{{- $tenantId := required "adls.auth.managedIdentity.tenantId is required when adls.auth.type is managedIdentity" ($msi.tenantId | default "" | toString | trim) }}
{{- $clientId := required "adls.auth.managedIdentity.clientId is required when adls.auth.type is managedIdentity" ($msi.clientId | default "" | toString | trim) }}
{{- $_ := set $conf (printf "celeborn.hadoop.fs.azure.account.auth.type.%s" $host) "OAuth" }}
{{- $_ := set $conf (printf "celeborn.hadoop.fs.azure.account.oauth.provider.type.%s" $host) "org.apache.hadoop.fs.azurebfs.oauth2.MsiTokenProvider" }}
{{- $_ := set $conf (printf "celeborn.hadoop.fs.azure.account.oauth2.msi.tenant.%s" $host) $tenantId }}
{{- $_ := set $conf (printf "celeborn.hadoop.fs.azure.account.oauth2.client.id.%s" $host) $clientId }}
{{- else if eq $authType "credentialProvider" }}
{{- $rawPath := ($auth.credentialProvider | default dict).path | default "" | toString }}
{{- $adlsProviders := list }}
{{- range splitList "," $rawPath }}
{{- $entry := . | trim }}
{{- if and $entry (not (has $entry $adlsProviders)) }}
{{- $adlsProviders = append $adlsProviders $entry }}
{{- end }}
{{- end }}
{{- if eq (len $adlsProviders) 0 }}
{{- fail "adls.auth.credentialProvider.path is required when adls.auth.type is credentialProvider" }}
{{- end }}
{{- $providers := list }}
{{- $existingPath := index $conf "celeborn.hadoop.hadoop.security.credential.provider.path" | default "" | toString }}
{{- range splitList "," $existingPath }}
{{- $entry := . | trim }}
{{- if and $entry (not (has $entry $providers)) }}
{{- $providers = append $providers $entry }}
{{- end }}
{{- end }}
{{- range $adlsProviders }}
{{- if not (has . $providers) }}
{{- $providers = append $providers . }}
{{- end }}
{{- end }}
{{- $_ := set $conf (printf "celeborn.hadoop.fs.azure.account.auth.type.%s" $host) "SharedKey" }}
{{- $_ := set $conf "celeborn.hadoop.hadoop.security.credential.provider.path" (join "," $providers) }}
{{- else }}
{{- fail (printf "adls.auth.type %q must be managedIdentity or credentialProvider" $authType) }}
{{- end }}
{{- $_ := include "celeborn.storage.addAvailableType" (dict "conf" $conf "type" "HDFS") }}
{{- $_ := set $conf "celeborn.storage.hdfs.dir" $dir }}
{{- end }}
{{- end }}

{{/*
Add the S3 settings to the Celeborn configuration dict "conf" when "s3.enabled" is true.
*/}}
{{- define "celeborn.s3.conf" -}}
{{- $conf := .conf }}
{{- $s3 := .s3 | default dict }}
{{- if $s3.enabled }}
{{- $dir := required "s3.dir is required when s3.enabled is true" $s3.dir }}
{{- /* Celeborn's own check (Utils.S3_REGEX); a non-matching dir silently disables S3. */}}
{{- if not (regexMatch "^s3a?://[a-z0-9][a-z0-9-]{1,61}[a-z0-9](/.*)?$" $dir) }}
{{- fail (printf "s3.dir %q must look like s3a://<bucket>/<path>, with no dots in the bucket name" $dir) }}
{{- end }}
{{- $region := required "s3.region is required when s3.enabled is true" $s3.region }}
{{- $_ := include "celeborn.storage.addAvailableType" (dict "conf" $conf "type" "S3") }}
{{- $_ := set $conf "celeborn.storage.s3.dir" $dir }}
{{- $_ := set $conf "celeborn.storage.s3.endpoint.region" $region }}
{{- end }}
{{- end }}

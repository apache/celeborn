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
Common labels for Celeborn worker resources
*/}}
{{- define "celeborn.worker.labels" -}}
{{ include "celeborn.labels" . }}
app.kubernetes.io/role: worker
{{- if .zone }}
celeborn.apache.org/zone: {{ .zone.name }}
{{- end }}
{{- end }}

{{/*
Selector labels for Celeborn worker pods. The zone label is only added when rendering
within a zone context, so that cluster-wide selectors (service, pod monitor) keep
matching the workers of every zone.
*/}}
{{- define "celeborn.worker.selectorLabels" -}}
{{ include "celeborn.selectorLabels" . }}
app.kubernetes.io/role: worker
{{- if .zone }}
celeborn.apache.org/zone: {{ .zone.name }}
{{- end }}
{{- end }}

{{/*
Create the name of the worker service to use
*/}}
{{- define "celeborn.worker.service.name" -}}
{{ include "celeborn.fullname" . }}-worker-svc
{{- end }}

{{/*
Create worker Service ports: the http port if metrics is enabled, and the fixed worker ports if
`worker.recovery` is enabled.
*/}}
{{- define "celeborn.worker.service.port" -}}
{{- $metricsEnabled := true -}}
{{- $workerPort := 9096 -}}
{{- range $key, $val := .Values.celeborn }}
{{- if eq $key "celeborn.metrics.enabled" }}
{{- $metricsEnabled = $val -}}
{{- end }}
{{- if eq $key "celeborn.worker.http.port" }}
{{- $workerPort = $val -}}
{{- end }}
{{- end }}
{{- $metricsEnabled = eq (toString $metricsEnabled) "true" }}
{{- $recoveryPorts := include "celeborn.worker.recovery.ports" . | fromYaml }}
{{- if or $metricsEnabled $recoveryPorts -}}
ports:
{{- if $metricsEnabled }}
  - port: {{ $workerPort }}
    targetPort: {{ $workerPort }}
    protocol: TCP
    name: celeborn-worker-http
{{- end }}
{{- range $name, $port := $recoveryPorts }}
  - port: {{ $port }}
    targetPort: {{ $name }}
    protocol: TCP
    name: celeborn-worker-{{ $name }}
{{- end }}
{{- end }}
{{- end }}

{{/*
Validate an effective recovery port against its listener's inclusive bounds. Accepts an
integer or a base-10 integer string without leading zeros and returns its canonical value.
*/}}
{{- define "celeborn.worker.recovery.validatePort" -}}
{{- $raw := .value -}}
{{- $portNum := 0 -}}
{{- $valid := false -}}
{{- if or (kindIs "int" $raw) (kindIs "int64" $raw) (kindIs "float64" $raw) -}}
{{- if and (ge (float64 $raw) (float64 .min)) (le (float64 $raw) (float64 .max)) (eq (float64 $raw) (floor $raw)) -}}
{{- $portNum = int $raw -}}
{{- $valid = true -}}
{{- end -}}
{{- else if kindIs "string" $raw -}}
{{- $rawStr := trim $raw -}}
{{- if regexMatch "^[1-9][0-9]*$" $rawStr -}}
{{- $parsed := atoi $rawStr -}}
{{- if and (ge $parsed .min) (le $parsed .max) (eq (toString $parsed) $rawStr) -}}
{{- $portNum = $parsed -}}
{{- $valid = true -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- if not $valid -}}
{{- fail (printf "worker.recovery requires %s to be an integer between %d and %d, got %v" .key .min .max $raw) -}}
{{- end -}}
{{- $portNum -}}
{{- end -}}

{{/*
Fixed worker ports when `worker.recovery` is enabled, as YAML keyed by the port's short name
(rpc, fetch, push, replicate, and internal when `celeborn.internal.port.enabled` is true).
A port set under `celeborn` wins over `worker.recovery.ports`. Validates that every effective
active worker port (including `celeborn.worker.http.port`) is in its listener's range and that no
two active worker ports collide.
Empty when `worker.recovery` is disabled or absent.
*/}}
{{- define "celeborn.worker.recovery.ports" -}}
{{- $ports := dict -}}
{{- $worker := .Values.worker | default dict -}}
{{- $recovery := $worker.recovery | default dict -}}
{{- if $recovery.enabled -}}
{{- $recoveryPorts := $recovery.ports | default dict -}}
{{- $celeborn := .Values.celeborn | default dict -}}
{{- $defaults := dict "rpc" 9091 "fetch" 9092 "push" 9093 "replicate" 9094 "internal" 9095 -}}
{{- $portNames := list "rpc" "fetch" "push" "replicate" -}}
{{- $internalEnabled := eq (get $celeborn "celeborn.internal.port.enabled" | default "" | toString | trim | lower) "true" -}}
{{- if $internalEnabled -}}
{{- $portNames = append $portNames "internal" -}}
{{- end -}}
{{- $seen := dict -}}
{{- $httpKey := "celeborn.worker.http.port" -}}
{{- $httpRaw := 9096 -}}
{{- if hasKey $celeborn $httpKey -}}
{{- $httpRaw = get $celeborn $httpKey -}}
{{- end -}}
{{- $httpPort := include "celeborn.worker.recovery.validatePort" (dict "key" $httpKey "value" $httpRaw "min" 1024 "max" 65534) | atoi -}}
{{- $_ := set $seen (toString $httpPort) $httpKey -}}
{{- range $name := $portNames -}}
{{- $key := printf "celeborn.worker.%s.port" $name -}}
{{- $raw := get $defaults $name -}}
{{- if hasKey $recoveryPorts $name -}}
{{- $raw = get $recoveryPorts $name -}}
{{- end -}}
{{- if hasKey $celeborn $key -}}
{{- $raw = get $celeborn $key -}}
{{- end -}}
{{- $min := ternary 1024 1 (or (eq $name "rpc") (eq $name "internal")) -}}
{{- $portNum := include "celeborn.worker.recovery.validatePort" (dict "key" $key "value" $raw "min" $min "max" 65535) | atoi -}}
{{- $portKey := toString $portNum -}}
{{- if hasKey $seen $portKey -}}
{{- fail (printf "worker.recovery has duplicate port %d for %s and %s" $portNum (get $seen $portKey) $key) -}}
{{- end -}}
{{- $_ := set $seen $portKey $key -}}
{{- $_ := set $ports $name $portNum -}}
{{- end -}}
{{- end -}}
{{- toYaml $ports -}}
{{- end -}}

{{/*
Celeborn configuration that `worker.recovery` adds, as YAML: the fixed worker ports and
`celeborn.worker.graceful.shutdown.recoverPath`. Keys already set under `celeborn` are left out,
so the user's value is the one in the config file. Empty when `worker.recovery` is disabled or
absent.
*/}}
{{- define "celeborn.worker.recovery.conf" -}}
{{- $conf := dict -}}
{{- $worker := .Values.worker | default dict -}}
{{- $recovery := $worker.recovery | default dict -}}
{{- $celeborn := .Values.celeborn | default dict -}}
{{- if $recovery.enabled -}}
{{- range $name, $port := include "celeborn.worker.recovery.ports" . | fromYaml -}}
{{- $key := printf "celeborn.worker.%s.port" $name -}}
{{- if not (hasKey $celeborn $key) -}}
{{- $_ := set $conf $key ($port | int) -}}
{{- end -}}
{{- end -}}
{{- $recoverKey := "celeborn.worker.graceful.shutdown.recoverPath" -}}
{{- if not (hasKey $celeborn $recoverKey) -}}
{{- $path := $recovery.recoverPath | default "" | toString | trim -}}
{{- if not $path -}}
{{- $vctByName := dict -}}
{{- range $vct := ($worker.volumeClaimTemplates | default list) -}}
{{- if kindIs "map" $vct -}}
{{- $meta := $vct.metadata | default dict -}}
{{- if and (kindIs "map" $meta) $meta.name -}}
{{- $_ := set $vctByName (toString $meta.name) $vct -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- $volByName := dict -}}
{{- range $vol := ($worker.volumes | default list) -}}
{{- if and (kindIs "map" $vol) $vol.name -}}
{{- $_ := set $volByName (toString $vol.name) $vol -}}
{{- end -}}
{{- end -}}
{{- $nonDirHostPaths := list "File" "FileOrCreate" "Socket" "CharDevice" "BlockDevice" -}}
{{- $podNameEnvVars := dict -}}
{{- $drain := $worker.drain | default dict -}}
{{- if and (kindIs "map" $drain) (eq (toString ($drain.enabled | default false) | trim | lower) "true") -}}
{{- $_ := set $podNameEnvVars "POD_NAME" true -}}
{{- end -}}
{{- range $env := ($worker.env | default list) -}}
{{- if kindIs "map" $env -}}
{{- $envName := $env.name | default "" | toString | trim -}}
{{- if $envName -}}
{{- $hasValue := and (hasKey $env "value") (not (kindIs "invalid" $env.value)) (ne (toString $env.value) "") -}}
{{- $vf := $env.valueFrom | default dict -}}
{{- $isMetadataName := false -}}
{{- if and (not $hasValue) (kindIs "map" $vf) (hasKey $vf "fieldRef") (kindIs "map" $vf.fieldRef) -}}
{{- if and (not (hasKey $vf "configMapKeyRef")) (not (hasKey $vf "secretKeyRef")) (not (hasKey $vf "resourceFieldRef")) -}}
{{- if eq ($vf.fieldRef.fieldPath | default "" | toString | trim) "metadata.name" -}}
{{- $isMetadataName = true -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- if $isMetadataName -}}
{{- $_ := set $podNameEnvVars $envName true -}}
{{- else -}}
{{- $_ := unset $podNameEnvVars $envName -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- $durableMount := "" -}}
{{- $ephemeralMount := "" -}}
{{- $sawSharedMount := false -}}
{{- range $mount := ($worker.volumeMounts | default list) -}}
{{- if and (kindIs "map" $mount) (not $durableMount) -}}
{{- $mountName := $mount.name | default "" | toString -}}
{{- $mountPath := $mount.mountPath | default "" | toString | trim -}}
{{- $readOnly := eq (toString ($mount.readOnly | default false) | trim | lower) "true" -}}
{{- if and $mountName $mountPath (not $readOnly) -}}
{{- if hasKey $vctByName $mountName -}}
{{- $vct := get $vctByName $mountName -}}
{{- $spec := $vct.spec | default dict -}}
{{- $modes := list -}}
{{- if kindIs "map" $spec -}}
{{- $modes = $spec.accessModes | default list -}}
{{- end -}}
{{- $onlyReadOnly := and (eq (len $modes) 1) (has "ReadOnlyMany" $modes) -}}
{{- if not $onlyReadOnly -}}
{{- $durableMount = $mountPath -}}
{{- end -}}
{{- else if hasKey $volByName $mountName -}}
{{- $vol := get $volByName $mountName -}}
{{- if or (and (hasKey $vol "persistentVolumeClaim") (kindIs "map" $vol.persistentVolumeClaim)) (and (hasKey $vol "nfs") (kindIs "map" $vol.nfs)) -}}
{{- $volReadOnly := false -}}
{{- if and (hasKey $vol "persistentVolumeClaim") (kindIs "map" $vol.persistentVolumeClaim) -}}
{{- $volReadOnly = eq (toString ($vol.persistentVolumeClaim.readOnly | default false) | trim | lower) "true" -}}
{{- else -}}
{{- $volReadOnly = eq (toString ($vol.nfs.readOnly | default false) | trim | lower) "true" -}}
{{- end -}}
{{- if not $volReadOnly -}}
{{- $hasSubPath := and (hasKey $mount "subPath") (not (kindIs "invalid" $mount.subPath)) (ne (toString $mount.subPath | trim) "") -}}
{{- $subPathExpr := $mount.subPathExpr | default "" | toString | trim -}}
{{- $isolated := false -}}
{{- if and (not $hasSubPath) $subPathExpr (not (hasPrefix "/" $subPathExpr)) (not (regexMatch `(^|/)\.\.(/|$)` $subPathExpr)) -}}
{{- range $envName, $_ := $podNameEnvVars -}}
{{- if not $isolated -}}
{{- $pattern := printf `(^|[^$])(\$\$)*\$\(%s\)` (regexQuoteMeta $envName) -}}
{{- if regexMatch $pattern $subPathExpr -}}
{{- $isolated = true -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- if $isolated -}}
{{- $durableMount = $mountPath -}}
{{- else -}}
{{- $sawSharedMount = true -}}
{{- end -}}
{{- end -}}
{{- else if and (hasKey $vol "hostPath") (kindIs "map" $vol.hostPath) -}}
{{- $hpType := $vol.hostPath.type | default "" | toString -}}
{{- if not (has $hpType $nonDirHostPaths) -}}
{{- $durableMount = $mountPath -}}
{{- end -}}
{{- else if and (not $ephemeralMount) (hasKey $vol "emptyDir") (kindIs "map" $vol.emptyDir) -}}
{{- $ephemeralMount = $mountPath -}}
{{- else if and (not $ephemeralMount) (hasKey $vol "ephemeral") (kindIs "map" $vol.ephemeral) -}}
{{- $ephemVct := $vol.ephemeral.volumeClaimTemplate | default dict -}}
{{- $ephemSpec := dict -}}
{{- if kindIs "map" $ephemVct -}}
{{- $ephemSpec = $ephemVct.spec | default dict -}}
{{- end -}}
{{- $ephemModes := list -}}
{{- if kindIs "map" $ephemSpec -}}
{{- $ephemModes = $ephemSpec.accessModes | default list -}}
{{- end -}}
{{- if not (and (eq (len $ephemModes) 1) (has "ReadOnlyMany" $ephemModes)) -}}
{{- $ephemeralMount = $mountPath -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- $selectedMount := $durableMount | default $ephemeralMount -}}
{{- if not $selectedMount -}}
{{- if $sawSharedMount -}}
{{- fail "worker.recovery cannot derive recoverPath from a shared persistentVolumeClaim or nfs volume without per-pod isolation; use worker.volumeClaimTemplates, set volumeMounts[].subPathExpr using an env var from metadata.name, or set worker.recovery.recoverPath on per-worker storage" -}}
{{- end -}}
{{- fail "worker.recovery needs worker.recovery.recoverPath, or a writable worker.volumeMounts entry backed by a storage volume or volumeClaimTemplate" -}}
{{- end -}}
{{- $path = printf "%s/recover" (trimSuffix "/" $selectedMount) -}}
{{- end -}}
{{- $_ := set $conf $recoverKey $path -}}
{{- end -}}
{{- end -}}
{{- toYaml $conf -}}
{{- end -}}

{{/*
Create the name of the worker priority class to use
*/}}
{{- define "celeborn.worker.priorityClass.name" -}}
{{- with .Values.worker.priorityClass.name -}}
{{ . }}
{{- else -}}
{{ include "celeborn.fullname" . }}-worker-priority-class
{{- end }}
{{- end }}

{{/*
Create the name of the worker statefulset to use
*/}}
{{- define "celeborn.worker.statefulSet.name" -}}
{{- if .zone -}}
{{ include "celeborn.fullname" . }}-worker-{{ .zone.name }}
{{- else -}}
{{ include "celeborn.fullname" . }}-worker
{{- end }}
{{- end }}

{{/*
Number of replicas for a worker statefulset. Without zone-aware replication this is
`worker.replicas` as-is; with it, `worker.replicas` is the total across all zones and each
zone gets `ceil(replicas / zones)` unless the zone overrides it.
*/}}
{{- define "celeborn.worker.replicas" -}}
{{- if .zone -}}
{{- /* Key presence, not truthiness: an explicit 0 parks a zone without removing it. */ -}}
{{- if and (hasKey .zone "replicas") (not (kindIs "invalid" .zone.replicas)) -}}
{{ .zone.replicas }}
{{- else -}}
{{ divf .Values.worker.replicas (len .Values.worker.zoneAwareReplication.zones) | ceil | int }}
{{- end }}
{{- else -}}
{{ .Values.worker.replicas }}
{{- end }}
{{- end }}

{{/*
Label selector used by the built-in autoscaling triggers. Scoped by pod name to this
statefulset's own workers, so releases sharing a namespace - or sharing a zone name - never
scale on each other's workers. The `zone` metric label is not enough on its own: it says
nothing about which release a worker belongs to. Neither says which Kubernetes cluster it runs
in, so a Prometheus holding several clusters needs `worker.autoscaling.extraSelector` as well.
*/}}
{{- define "celeborn.worker.autoscaling.selector" -}}
{{- /* Anchored on the ordinal, so statefulset `x-a` does not also match the pods of `x-a-y`. */ -}}
{{- $selector := printf "role=\"Worker\",namespace=\"%s\",pod=~\"%s-[0-9]+\"" .Release.Namespace (include "celeborn.worker.statefulSet.name" .) -}}
{{- /* An explicit null from an overlay means unset, not the matcher "<nil>". */ -}}
{{- $extra := .Values.worker.autoscaling.extraSelector -}}
{{- with ternary "" ($extra | toString) (kindIs "invalid" $extra) | trim | trimPrefix "," | trimSuffix "," -}}
{{- $selector = printf "%s,%s" $selector . -}}
{{- end -}}
{{ $selector }}
{{- end }}

{{/*
One gauge as the built-in triggers read it: the instant value, or its average over
`worker.autoscaling.window`. Takes a dict with `metric`, `selector` and `window`.
*/}}
{{- define "celeborn.worker.autoscaling.gauge" -}}
{{- $series := printf "metrics_%s_Value{%s}" .metric .selector -}}
{{- if .window -}}
{{ printf "avg_over_time(%s[%s])" $series .window }}
{{- else -}}
{{ $series }}
{{- end -}}
{{- end }}

{{/*
A trigger threshold as KEDA reads it: a finite decimal of at least 0.001. KEDA keeps the target
in whole milli-units, so anything smaller becomes zero, Kubernetes rejects a zero HPA target, and
an invalid one stops the ScaledObject's HPA - every trigger with it. Takes `name` and `value`.
*/}}
{{- define "celeborn.worker.autoscaling.threshold" -}}
{{- $value := ternary "" (.value | toString | trim) (kindIs "invalid" .value) -}}
{{- if not (and (regexMatch "^([0-9]+(\\.[0-9]*)?|\\.[0-9]+)([eE][+-]?[0-9]+)?$" $value) (ge (float64 $value) 0.001)) -}}
{{- fail (printf "%s must be a number of at least 0.001, got %q" .name $value) -}}
{{- end -}}
{{ $value | quote }}
{{- end }}

{{/*
Built-in autoscaling triggers, in front of any the user adds. All exclude a decommissioning
worker, whose disk stays full and whose slots stay allocated while it drains - counting it
would have the fleet scale out to replace capacity it is still holding. That check reads the
instant value even with a window, so a worker drops out as soon as its drain starts.
*/}}
{{- define "celeborn.worker.autoscaling.defaultTriggers" -}}
{{- $autoscaling := .Values.worker.autoscaling -}}
{{- /* Absent after `helm upgrade --reuse-values` from a chart without the block, or null from an overlay. */ -}}
{{- $diskUsage := $autoscaling.diskUsage | default dict -}}
{{- $memoryUsage := $autoscaling.memoryUsage | default dict -}}
{{- $activeSlots := $autoscaling.activeSlots | default dict -}}
{{- $selector := include "celeborn.worker.autoscaling.selector" . -}}
{{- $window := ternary "" ($autoscaling.window | toString | trim) (kindIs "invalid" $autoscaling.window) -}}
{{- /* A PromQL range: units largest first, each at most once (1m30s), and not zero. */ -}}
{{- if and $window (not (and (regexMatch "^([0-9]+y)?([0-9]+w)?([0-9]+d)?([0-9]+h)?([0-9]+m)?([0-9]+s)?([0-9]+ms)?$" $window) (regexMatch "[1-9]" $window))) -}}
{{- fail (printf "worker.autoscaling.window must be a positive PromQL duration such as 5m or 1m30s, got %q" $window) -}}
{{- end -}}
{{- $gauge := dict "selector" $selector "window" $window -}}
{{- $live := printf "and on (instance) metrics_IsDecommissioningWorker_Value{%s} == 0" $selector -}}
{{- if $diskUsage.enabled }}
{{- $aggregation := $diskUsage.aggregation | default "avg" | toString -}}
{{- if not (has $aggregation (list "max" "avg")) -}}
{{- fail (printf "worker.autoscaling.diskUsage.aggregation must be max or avg, got %q" $aggregation) -}}
{{- end }}
- type: prometheus
  {{- /* Value, not KEDA's AverageValue default: a ratio must not be divided by the replicas. */}}
  metricType: Value
  metadata:
    serverAddress: {{ required "worker.autoscaling.prometheusAddress is required by the built-in triggers" $autoscaling.prometheusAddress }}
    {{- /* Free space on healthy disks only: a failed disk keeps reporting its last free space. */}}
    {{- $healthyFree := include "celeborn.worker.autoscaling.gauge" (merge (dict "metric" "DeviceCelebornHealthyFreeBytes") $gauge) }}
    {{- /* Workers without the healthy free gauge fall back to the free space of all disks. */}}
    {{- $free := include "celeborn.worker.autoscaling.gauge" (merge (dict "metric" "DeviceCelebornFreeBytes") $gauge) }}
    {{- /* Workers without the effective capacity gauge fall back to the filesystem total. */}}
    {{- $capacity := include "celeborn.worker.autoscaling.gauge" (merge (dict "metric" "DeviceCelebornEffectiveCapacityBytes") $gauge) }}
    {{- $total := include "celeborn.worker.autoscaling.gauge" (merge (dict "metric" "DeviceCelebornTotalBytes") $gauge) }}
    query: {{ printf "%s((1 - (%s or %s) / ((%s > 0) or %s)) %s)" $aggregation $healthyFree $free $capacity $total $live | quote }}
    threshold: {{ include "celeborn.worker.autoscaling.threshold" (dict "name" "worker.autoscaling.diskUsage.threshold" "value" $diskUsage.threshold) }}
{{- end }}
{{- if $memoryUsage.enabled }}
- type: prometheus
  {{- /* Value, not KEDA's AverageValue default: a ratio must not be divided by the replicas. */}}
  metricType: Value
  metadata:
    serverAddress: {{ required "worker.autoscaling.prometheusAddress is required by the built-in triggers" $autoscaling.prometheusAddress }}
    query: {{ printf "max(%s %s)" (include "celeborn.worker.autoscaling.gauge" (merge (dict "metric" "DirectMemoryUsageRatio") $gauge)) $live | quote }}
    threshold: {{ include "celeborn.worker.autoscaling.threshold" (dict "name" "worker.autoscaling.memoryUsage.threshold" "value" $memoryUsage.threshold) }}
{{- end }}
{{- if $activeSlots.enabled }}
- type: prometheus
  {{- /* AverageValue: a count, so KEDA divides the total by the replicas and compares it per worker. */}}
  metricType: AverageValue
  metadata:
    serverAddress: {{ required "worker.autoscaling.prometheusAddress is required by the built-in triggers" $autoscaling.prometheusAddress }}
    query: {{ printf "sum(%s %s)" (include "celeborn.worker.autoscaling.gauge" (merge (dict "metric" "ActiveSlotsCount") $gauge)) $live | quote }}
    {{- $_ := required "worker.autoscaling.activeSlots.threshold is required when the active slots trigger is enabled" $activeSlots.threshold }}
    threshold: {{ include "celeborn.worker.autoscaling.threshold" (dict "name" "worker.autoscaling.activeSlots.threshold" "value" $activeSlots.threshold) }}
{{- end }}
{{- end }}

{{/*
HPA behavior for the scaled object. With `worker.drain.enabled` every scale-in waits for a
drain and the statefulset cannot grow meanwhile, so unless `behavior.scaleDown` is set it is
paced as slowly as the HPA allows: the highest recommendation of the past hour, then at most
one worker per 30 minutes.
*/}}
{{- define "celeborn.worker.autoscaling.behavior" -}}
{{- $behavior := deepCopy (.Values.worker.autoscaling.behavior | default dict) -}}
{{- /* An explicit null from an overlay unsets scaleDown, so it gets the default like an absent key. */ -}}
{{- if and (hasKey $behavior "scaleDown") (kindIs "invalid" $behavior.scaleDown) -}}
{{- $_ := unset $behavior "scaleDown" -}}
{{- end -}}
{{- if and .Values.worker.drain.enabled (not (hasKey $behavior "scaleDown")) -}}
{{- $_ := set $behavior "scaleDown" (dict "stabilizationWindowSeconds" 3600 "policies" (list (dict "type" "Pods" "value" 1 "periodSeconds" 1800))) -}}
{{- end -}}
{{- with $behavior }}{{ toYaml . }}{{ end -}}
{{- end }}

{{/*
Create the name of the worker podmonitor to use
*/}}
{{- define "celeborn.worker.podMonitor.name" -}}
{{ include "celeborn.fullname" . }}-worker-podmonitor
{{- end }}

{{/*
Create worker annotations if metrics is enabled
*/}}
{{- define "celeborn.worker.metrics.annotations" -}}
{{- $metricsEnabled := true -}}
{{- $metricsPath := "/metrics/prometheus" -}}
{{- $workerPort := 9096 -}}
{{- range $key, $val := .Values.celeborn }}
{{- if eq $key "celeborn.metrics.enabled" }}
{{- $metricsEnabled = $val -}}
{{- end }}
{{- if eq $key "celeborn.metrics.prometheus.path" }}
{{- $metricsPath = $val -}}
{{- end }}
{{- if eq $key "celeborn.worker.http.port" }}
{{- $workerPort = $val -}}
{{- end }}
{{- end }}
{{- if eq (toString $metricsEnabled) "true" -}}
prometheus.io/path: {{ $metricsPath }}
prometheus.io/port: '{{ $workerPort }}'
prometheus.io/scheme: 'http'
prometheus.io/scrape: 'true'
{{- end }}
{{- end }}

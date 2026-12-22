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
Create worker Service http port params if metrics is enabled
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
{{- if eq (toString $metricsEnabled) "true" -}}
ports:
  - port: {{ $workerPort }}
    targetPort: {{ $workerPort }}
    protocol: TCP
    name: celeborn-worker-http
{{- end }}
{{- end }}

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

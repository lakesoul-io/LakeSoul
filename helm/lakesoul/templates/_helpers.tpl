{{/*
SPDX-FileCopyrightText: 2026 LakeSoul Contributors

SPDX-License-Identifier: Apache-2.0
*/}}

{{- define "lakesoul-pg.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "lakesoul-pg.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name (include "lakesoul-pg.name" .) | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}

{{- define "lakesoul-pg.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "lakesoul-pg.labels" -}}
helm.sh/chart: {{ include "lakesoul-pg.chart" . }}
app.kubernetes.io/name: {{ include "lakesoul-pg.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{- define "lakesoul-pg.selectorLabels" -}}
app.kubernetes.io/name: {{ include "lakesoul-pg.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{- define "lakesoul-pg.image" -}}
{{- printf "%s:%s" .Values.image.repository (.Values.image.tag | toString) }}
{{- end }}

{{/*
Effective worker sizing/admission settings. A non-empty worker.profile selects
one complete workerProfiles entry; otherwise the explicit worker.* fields are
used (including worker.admission).
*/}}
{{- define "lakesoul-pg.workerProfile" -}}
{{- $name := default "" .Values.worker.profile -}}
{{- $globalAdmission := default dict .Values.worker.admission -}}
{{- $profile := dict -}}
{{- if $name -}}
{{- if not (hasKey .Values.workerProfiles $name) -}}
{{- fail (printf "worker.profile %q is not defined in workerProfiles (available: %s)" $name (keys .Values.workerProfiles | sortAlpha | join ", ")) -}}
{{- end -}}
{{- $profile = deepCopy (index .Values.workerProfiles $name) -}}
{{- $admission := dict -}}
{{- range $k, $v := (default dict $profile.admission) -}}
{{- $_ := set $admission $k $v -}}
{{- end -}}
{{- $queueSize := 128 -}}
{{- if hasKey $globalAdmission "queueSize" -}}
{{- $queueSize = index $globalAdmission "queueSize" -}}
{{- end -}}
{{- $_ := set $admission "queueSize" $queueSize -}}
{{- $waitTimeout := 60 -}}
{{- if hasKey $globalAdmission "waitTimeoutSecs" -}}
{{- $waitTimeout = index $globalAdmission "waitTimeoutSecs" -}}
{{- end -}}
{{- $_ := set $admission "waitTimeoutSecs" $waitTimeout -}}
{{- $_ := set $profile "admission" $admission -}}
{{- else -}}
{{- $admission := dict -}}
{{- range $k := list "queueSize" "waitTimeoutSecs" -}}
{{- if hasKey $globalAdmission $k -}}
{{- $_ := set $admission $k (index $globalAdmission $k) -}}
{{- end -}}
{{- end -}}
{{- $profile = dict "resources" .Values.worker.resources "threads" .Values.worker.threads "execution" .Values.worker.execution "admission" $admission -}}
{{- end -}}
{{- $overrides := default dict .Values.worker.overrides -}}
{{- if not (empty $overrides) -}}
{{- $profile = mergeOverwrite (deepCopy $profile) $overrides -}}
{{- end -}}
{{- $effectiveAdmission := default dict $profile.admission -}}
{{- if and (hasKey $effectiveAdmission "softMaxActiveTasks") (hasKey $effectiveAdmission "hardMaxActiveTasks") -}}
{{- $soft := int $effectiveAdmission.softMaxActiveTasks -}}
{{- $hard := int $effectiveAdmission.hardMaxActiveTasks -}}
{{- if lt $hard $soft -}}
{{- fail (printf "worker admission hardMaxActiveTasks (%d) must be greater than or equal to softMaxActiveTasks (%d)" $hard $soft) -}}
{{- end -}}
{{- end -}}
{{- $flagMap := dict "softMaxActiveTasks" "--soft-max-active-tasks" "hardMaxActiveTasks" "--hard-max-active-tasks" "queueSize" "--admission-queue-size" "waitTimeoutSecs" "--admission-wait-timeout-secs" -}}
{{- $extraArgs := default list .Values.worker.extraArgs -}}
{{- range $key := list "softMaxActiveTasks" "hardMaxActiveTasks" "queueSize" "waitTimeoutSecs" -}}
{{- if hasKey $effectiveAdmission $key -}}
{{- $flag := index $flagMap $key -}}
{{- range $arg := $extraArgs -}}
{{- if or (eq $arg $flag) (hasPrefix (printf "%s=" $flag) (toString $arg)) -}}
{{- fail (printf "worker.extraArgs contains %s; configure worker.profile, worker.admission, or worker.overrides instead" $flag) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- toYaml $profile -}}
{{- end }}

{{- define "lakesoul-pg.coordinatorServiceAccountName" -}}
{{- default (printf "%s-coordinator" (include "lakesoul-pg.fullname" .)) .Values.serviceAccount.coordinatorName }}
{{- end }}

{{- define "lakesoul-pg.workerServiceAccountName" -}}
{{- default (printf "%s-worker" (include "lakesoul-pg.fullname" .)) .Values.serviceAccount.workerName }}
{{- end }}

{{- define "lakesoul-pg.runnerServiceAccountName" -}}
{{- default (printf "%s-runner" (include "lakesoul-pg.fullname" .)) .Values.serviceAccount.runnerName }}
{{- end }}

{{- define "lakesoul-pg.metadataSecretName" -}}
{{- if .Values.metadata.existingSecret }}
{{- .Values.metadata.existingSecret }}
{{- else if and .Values.metadata.postgresql.enabled .Values.metadata.postgresql.existingSecret }}
{{- .Values.metadata.postgresql.existingSecret }}
{{- else }}
{{- printf "%s-metadata" (include "lakesoul-pg.fullname" .) }}
{{- end }}
{{- end }}

{{- define "lakesoul-pg.warehouseSecretName" -}}
{{- default (printf "%s-warehouse" (include "lakesoul-pg.fullname" .)) .Values.warehouse.existingSecret }}
{{- end }}

{{- define "lakesoul-pg.workerServiceName" -}}
{{- default (printf "%s-worker" (include "lakesoul-pg.fullname" .)) .Values.distributed.workerService }}
{{- end }}

{{- define "lakesoul-pg.postgresqlServiceName" -}}
{{- printf "%s-postgresql" (include "lakesoul-pg.fullname" .) }}
{{- end }}

{{- define "lakesoul-pg.postgresqlDatabase" -}}
{{- default "lakesoul" .Values.metadata.postgresql.database }}
{{- end }}

{{- define "lakesoul-pg.postgresqlUsername" -}}
{{- default "lakesoul" .Values.metadata.postgresql.username }}
{{- end }}

{{- define "lakesoul-pg.metadataEnv" -}}
- name: LAKESOUL_PG_URL
  valueFrom:
    secretKeyRef:
      name: {{ include "lakesoul-pg.metadataSecretName" . }}
      key: pg-url
- name: LAKESOUL_PG_USERNAME
  valueFrom:
    secretKeyRef:
      name: {{ include "lakesoul-pg.metadataSecretName" . }}
      key: pg-username
- name: LAKESOUL_PG_PASSWORD
  valueFrom:
    secretKeyRef:
      name: {{ include "lakesoul-pg.metadataSecretName" . }}
      key: pg-password
{{- end }}

{{- define "lakesoul-pg.warehouseEnv" -}}
{{- if eq .Values.warehouse.type "pvc" }}
- name: LAKESOUL_WAREHOUSE
  value: file:///warehouse
{{- else }}
- name: LAKESOUL_WAREHOUSE
  valueFrom:
    secretKeyRef:
      name: {{ include "lakesoul-pg.warehouseSecretName" . }}
      key: warehouse
- name: AWS_ENDPOINT
  valueFrom:
    secretKeyRef:
      name: {{ include "lakesoul-pg.warehouseSecretName" . }}
      key: aws-endpoint
- name: AWS_BUCKET
  valueFrom:
    secretKeyRef:
      name: {{ include "lakesoul-pg.warehouseSecretName" . }}
      key: aws-bucket
- name: AWS_ACCESS_KEY_ID
  valueFrom:
    secretKeyRef:
      name: {{ include "lakesoul-pg.warehouseSecretName" . }}
      key: aws-access-key-id
- name: AWS_SECRET_ACCESS_KEY
  valueFrom:
    secretKeyRef:
      name: {{ include "lakesoul-pg.warehouseSecretName" . }}
      key: aws-secret-access-key
- name: AWS_S3_VIRTUAL_HOST_STYLE
  valueFrom:
    secretKeyRef:
      name: {{ include "lakesoul-pg.warehouseSecretName" . }}
      key: aws-s3-virtual-host-style
      optional: true
{{- end }}
{{- end }}

{{- define "lakesoul-pg.warehouseVolume" -}}
{{- if eq .Values.warehouse.type "pvc" }}
- name: warehouse
  persistentVolumeClaim:
    claimName: {{ default (printf "%s-warehouse" (include "lakesoul-pg.fullname" .)) .Values.warehouse.pvc.existingClaim }}
{{- end }}
{{- end }}

{{- define "lakesoul-pg.warehouseVolumeMount" -}}
{{- if eq .Values.warehouse.type "pvc" }}
- name: warehouse
  mountPath: /warehouse
{{- end }}
{{- end }}



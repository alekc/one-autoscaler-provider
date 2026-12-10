{{- define "oap.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "oap.fullname" -}}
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

{{- define "oap.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{ include "oap.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/* Selector labels are immutable after the first install. */}}
{{- define "oap.selectorLabels" -}}
app.kubernetes.io/name: {{ include "oap.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{- define "oap.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "oap.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- required "serviceAccount.name is required when serviceAccount.create is false" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{- define "oap.image" -}}
{{- if .Values.image.digest }}
{{- printf "%s@%s" .Values.image.repository .Values.image.digest }}
{{- else }}
{{- printf "%s:%s" .Values.image.repository (default .Chart.AppVersion .Values.image.tag) }}
{{- end }}
{{- end }}

{{/* "true" when the provider runs the Node GC (args.node-gc, a boolean). */}}
{{- define "oap.nodeGC" -}}
{{- if index .Values.args "node-gc" }}true{{ else }}false{{ end }}
{{- end }}

{{/* "true" when the provider approves serving CSRs (args.csr-approve). */}}
{{- define "oap.csrApprove" -}}
{{- if index .Values.args "csr-approve" }}true{{ else }}false{{ end }}
{{- end }}

{{/* "true" when the provider approves client CSRs (args.csr-approve-client). */}}
{{- define "oap.csrApproveClient" -}}
{{- if index .Values.args "csr-approve-client" }}true{{ else }}false{{ end }}
{{- end }}

{{/* "true" when the worker config is pushed to the Talos API. */}}
{{- define "oap.talosAPI" -}}
{{- if eq (default "user-data" .Values.workerConfigDelivery) "talos-api" }}true{{ else }}false{{ end }}
{{- end }}

{{/* "true" when the provider calls the Kubernetes API (GC, tokens, CSRs). */}}
{{- define "oap.kubeAPI" -}}
{{- if or (eq (include "oap.nodeGC" .) "true") .Values.bootstrapToken.ttl (eq (include "oap.csrApprove" .) "true") (eq (include "oap.csrApproveClient" .) "true") (eq (include "oap.talosAPI" .) "true") }}true{{ else }}false{{ end }}
{{- end }}

{{/* "true" when any tls-* arg is set, so the gRPC port needs mTLS. */}}
{{- define "oap.tls" -}}
{{- $a := .Values.args }}
{{- if or (index $a "tls-cert") (index $a "tls-key") (index $a "tls-client-ca") }}true{{ else }}false{{ end }}
{{- end }}

{{/* Refuses settings that would expose or misconfigure the gRPC port. */}}
{{- define "oap.validate" -}}
{{- $tls := eq (include "oap.tls" .) "true" }}
{{- if not (or .Values.networkPolicy.enabled $tls .Values.allowUnauthenticatedGRPC) }}
{{- fail "the gRPC port can create and delete VMs: set networkPolicy.enabled, the tls-* args, or allowUnauthenticatedGRPC=true" }}
{{- end }}
{{- if and (eq (include "oap.csrApproveClient" .) "true") (not .Values.bootstrapToken.ttl) }}
{{- fail "args.csr-approve-client approves only tokens the provider minted: set bootstrapToken.ttl" }}
{{- end }}
{{- if and (eq (include "oap.csrApproveClient" .) "true") (or (not .Values.bootstrapToken.groups) (has "system:bootstrappers:nodes" (splitList "," .Values.bootstrapToken.groups))) }}
{{- fail "args.csr-approve-client needs bootstrapToken.groups set, without system:bootstrappers:nodes: that group's client CSRs are auto-approved for any node name" }}
{{- end }}
{{- if and (eq (include "oap.talosAPI" .) "true") .Values.networkPolicy.enabled (not .Values.networkPolicy.talosAPI) }}
{{- fail "workerConfigDelivery=talos-api with networkPolicy.enabled needs networkPolicy.talosAPI: the CIDRs of the pool VMs and port 50000, or the push is blocked" }}
{{- end }}
{{- $cc := .Values.clusterAutoscaler.cloudConfig }}
{{- $ct := default dict $cc.tls }}
{{- $set := list }}
{{- range $k := list "cert" "key" "cacert" }}{{- if and (index $ct $k) (trim (toString (index $ct $k))) }}{{- $set = append $set $k }}{{- end }}{{- end }}
{{- if and $cc.create $set (ne (len $set) 3) }}
{{- fail "clusterAutoscaler.cloudConfig.tls.cert, key and cacert must be set together" }}
{{- end }}
{{- if and $cc.create $tls (not $set) }}
{{- fail "the tls-* args make the gRPC port require client certificates: set clusterAutoscaler.cloudConfig.tls.cert, key and cacert, or manage the cloud-config yourself with create=false" }}
{{- end }}
{{- if and $cc.create $set (not $tls) }}
{{- fail "clusterAutoscaler.cloudConfig.tls is set but the tls-* args are not: a TLS client cannot talk to a plain gRPC server" }}
{{- end }}
{{- end }}

{{/* Cilium port entries for DNS: every configured port, UDP and TCP. */}}
{{- define "oap.dnsPorts" -}}
{{- range (default (list "53") (default dict .Values.networkPolicy.dns).ports) }}
- port: {{ . | toString | quote }}
  protocol: UDP
- port: {{ . | toString | quote }}
  protocol: TCP
{{- end }}
{{- end }}

{{/* The distinct talosAPI ports, as a JSON array. */}}
{{- define "oap.talosPorts" -}}
{{- $ports := list }}
{{- range .Values.networkPolicy.talosAPI }}{{- $ports = append $ports (toString .port) }}{{- end }}
{{- $ports | uniq | toJson }}
{{- end }}

{{/* An args value as text; whole numbers never in exponent form. */}}
{{- define "oap.argValue" -}}
{{- if kindIs "float64" . }}{{ int64 . }}{{ else }}{{ . }}{{ end }}
{{- end }}

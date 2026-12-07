{{- define "octovault.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end }}

{{- define "octovault.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name (include "octovault.name" .) | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}

{{- define "octovault.serviceaccount" -}}
{{- if .Values.serviceAccount.name }}
{{- .Values.serviceAccount.name }}
{{- else }}
{{- printf "octovault-controller-manager" }}
{{- end }}
{{- end }}}}


{{- define "octovault.labels" -}}
app.kubernetes.io/name: {{ include "octovault.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Return the image tag.
If .Values.image.tag is set, use it.
Otherwise, fall back to .Chart.AppVersion.
*/}}
{{- define "octovault.imageTag" -}}
{{- default .Chart.AppVersion .Values.image.tag -}}
{{- end }}

{{/*
octovault.intEnv renders an integer setting as a quoted env value.
Numbers go through int64, so an unquoted large number does not render as 2e+06.
Strings are passed through untouched, so an invalid value reaches the controller as written
and is reported there, instead of being turned into "0". Other values (1.5, true) fail rendering
instead of silently becoming 1 or 0. Call it through octovault.intEnvFrom, which handles a missing key.
*/}}
{{- define "octovault.intEnv" -}}
{{- if kindIs "string" . -}}
{{- quote . -}}
{{- else if or (kindIs "int" .) (kindIs "int64" .) (and (kindIs "float64" .) (eq (float64 .) (float64 (int64 .)))) -}}
{{- int64 . | quote -}}
{{- else -}}
{{- fail (printf "integer setting has a non-integer value %v (%s); use a whole number" . (kindOf .)) -}}
{{- end -}}
{{- end }}

{{/*
octovault.intEnvFrom renders key from the env map with octovault.intEnv, or default when the key is missing
(e.g. helm upgrade --reuse-values from a release that predates the setting; a null in values also removes
the key). A value that is present is passed through as is, so 0 or "" still reaches the controller and lets
a --max-workers flag in extraArgs take over, as it did before this helper.
Usage: include "octovault.intEnvFrom" (list .Values.controller.env "MAX_WORKERS" 1)
*/}}
{{- define "octovault.intEnvFrom" -}}
{{- $env := index . 0 | default dict -}}
{{- $key := index . 1 -}}
{{- if hasKey $env $key -}}
{{- include "octovault.intEnv" (index $env $key) -}}
{{- else -}}
{{- include "octovault.intEnv" (index . 2) -}}
{{- end -}}
{{- end }}

{{/*
octovault.ncp renders .Values.controller.ncp as YAML when NCP is enabled, and nothing otherwise, so callers can
use (include "octovault.ncp" .) | fromYaml with "with". A missing ncp block (helm upgrade --reuse-values from a
release that predates it) counts as disabled. Settings that cannot work fail rendering here instead of making the
controller exit at startup.
*/}}
{{- define "octovault.ncp" -}}
{{- $ncp := .Values.controller.ncp | default dict -}}
{{- if $ncp.enabled -}}
{{- $creds := $ncp.credentials | default dict -}}
{{- $sources := 0 -}}
{{- if $creds.existingSecret }}{{ $sources = add1 $sources }}{{ end -}}
{{- if $ncp.podIdentity }}{{ $sources = add1 $sources }}{{ end -}}
{{- if $ncp.useServerRole }}{{ $sources = add1 $sources }}{{ end -}}
{{- if ne $sources 1 -}}
{{- fail "controller.ncp.enabled needs exactly one credential source: credentials.existingSecret, podIdentity or useServerRole" -}}
{{- end -}}
{{- toYaml $ncp -}}
{{- end -}}
{{- end }}

{{/*
octovault.ncpKeySecret the Secret holding the NCP static keys, or nothing.
*/}}
{{- define "octovault.ncpKeySecret" -}}
{{- with (include "octovault.ncp" .) | fromYaml -}}
{{- with .credentials }}{{ .existingSecret | default "" }}{{ end -}}
{{- end -}}
{{- end }}

{{/*
octovault.ncpPodIdentity "true" when the pod should get the nks.ncloud.com/pod-identity label, or nothing.
NKS limits namespace + ServiceAccount name to 38 characters; a longer pair would never get credentials.
*/}}
{{- define "octovault.ncpPodIdentity" -}}
{{- with (include "octovault.ncp" .) | fromYaml -}}
{{- if .podIdentity -}}
{{- $sa := default (include "octovault.fullname" $) $.Values.serviceAccount.name -}}
{{- if gt (add (len $.Release.Namespace) (len $sa)) 38 -}}
{{- fail (printf "controller.ncp.podIdentity: namespace %q + ServiceAccount %q is longer than the 38 characters NKS Pod Identity allows; set a shorter serviceAccount.name (e.g. octovault)" $.Release.Namespace $sa) -}}
{{- end -}}
true
{{- end -}}
{{- end -}}
{{- end }}

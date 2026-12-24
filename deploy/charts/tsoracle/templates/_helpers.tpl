{{- define "tsoracle.name" -}}{{ .Release.Name }}{{- end -}}
{{- define "tsoracle.peerService" -}}{{ .Release.Name }}-peer{{- end -}}
{{- define "tsoracle.image" -}}{{ .Values.image.repository }}:{{ .Values.image.tag | default .Chart.AppVersion }}{{- end -}}
{{- define "tsoracle.replicas" -}}{{ if eq .Values.driver "file" }}1{{ else }}{{ .Values.replicas }}{{ end }}{{- end -}}
{{- define "tsoracle.labels" -}}
app.kubernetes.io/name: tsoracle
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}
{{- define "tsoracle.validate" -}}
{{- if eq (toString .Values.driver) "paxos" }}{{ fail "driver=paxos: the paxos driver is removed. Do not change this release to another driver: the new timestamps can be equal to or lower than the timestamps that the paxos cluster issued. See https://github.com/prisma-risk/tsoracle/blob/main/docs/deployment.md#the-paxos-driver-is-removed" }}{{- end }}
{{- if not (has .Values.driver (list "file" "openraft")) }}{{ fail "driver must be file or openraft" }}{{- end }}
{{- if and .Values.tls.enabled (not .Values.tls.secretName) }}{{ fail "tls.enabled requires tls.secretName" }}{{- end }}
{{- if and (ne .Values.driver "file") (not .Values.tls.enabled) (not .Values.tls.allowInsecurePeer) }}{{ fail "driver=openraft exposes a consensus peer port that runs unauthenticated plaintext when tls.enabled=false; set tls.enabled=true with tls.secretName to enable peer mTLS, or set tls.allowInsecurePeer=true to intentionally deploy plaintext consensus (e.g. dev/test behind a NetworkPolicy)" }}{{- end }}
{{- if and (eq .Values.driver "file") (gt (int .Values.replicas) 1) }}{{ fail "driver=file is single-node; set replicas: 1" }}{{- end }}
{{- end -}}

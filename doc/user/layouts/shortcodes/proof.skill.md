{{- /* Skill output: the explanation, then the customer proof as Markdown */ -}}
{{- $p := index hugo.Data.homepage.proof (.Get "name") -}}
{{ .Inner | strings.TrimSpace }}

**{{ $p.customer }}**

| Metric | Before | With Materialize |
| --- | --- | --- |
{{- range $p.stats }}
| {{ .label }} | {{ .before }} | {{ .after }} |
{{- end }}

{{ with $p.summary }}{{ . }}

{{ end -}}
> "{{ $p.quote }}" ({{ $p.attribution }})

[Read the {{ $p.customer }} story]({{ $p.url }})

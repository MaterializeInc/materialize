{{- /* Skill output: render a card as a list item */ -}}
{{- $title := .Get "title" -}}
- **{{ with .Get "href" }}[{{ $title }}]({{ . }}){{ else }}{{ $title }}{{ end }}**: {{ .Inner | strings.TrimSpace }}

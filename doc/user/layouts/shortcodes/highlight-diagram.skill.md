{{- /* Skill output: link the full diagram once, and keep only the caption at each highlighted step. */ -}}
{{- $svg := readFile (path.Join "static" (.Get "src")) -}}
{{- $title := index (findRESubmatch `<title[^>]*>([^<]*)</title>` $svg 1) 0 1 -}}
{{- if .Get "highlight" -}}
{{- with .Get "caption" }}_{{ . }}_{{ end -}}
{{- else -}}
![{{ $title }}]({{ (.Get "src") | relURL }})
{{- end -}}

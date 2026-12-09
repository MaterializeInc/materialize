{{- /* Skill output: render the agent prompt as a code block */ -}}
{{- $p := partial "agent-prompt.html" . -}}
```text
{{ $p.task }} Fetch {{ $p.url }} and follow it.{{ with $p.then }} {{ . }}{{ end }}
```

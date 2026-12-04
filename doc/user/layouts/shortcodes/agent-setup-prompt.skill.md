{{- /* Skill output: render the agent prompt as a code block */ -}}
{{- $url := printf "%s%s" (partial "site-origin.html" .) ("prompts/agent-setup.md" | relURL) -}}
```text
Set me up with Materialize. Fetch {{ $url }} and follow it.
```

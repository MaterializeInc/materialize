# Scratch AWS access Buildkite Plugin

A [Buildkite plugin] that assumes a role with nearly unrestricted access to a
scratch AWS account. The following environment variables are set:

* `AWS_ACCESS_KEY_ID`
* `AWS_SECRET_ACCESS_KEY`
* `AWS_SESSION_TOKEN`

The credentials are valid for 12 hours.

For longer runs on an agent with an instance profile, set `refresh: true`.
This sets `AWS_CONFIG_FILE` on the host. Commands inside ci-builder should set
`AWS_CONFIG_FILE` to `CI_SCRATCH_AWS_CONFIG_FILE` to use the same profile.
The profile requests a fresh attributed session when needed, including during
cleanup.

## Example

```yml
steps:
  - id: aws-requiring-step
    plugins:
      - ./ci/plugins/scratch-aws-access
```

[Buildkite plugin]: https://buildkite.com/docs/agent/v3/plugins

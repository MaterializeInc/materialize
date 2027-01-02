# CI overview

Our continuous integration provider is [Buildkite]. It works much like Travis or
Circle CI, if you're familiar with either of those providers, except that you
are required to bring your own hardware for the build agents.

Buildkite's model is built around "pipelines", which are independent chains
of commands that can be automatically triggered in response to pushes,
new pull requests, or manual UI actions. We have multiple pipelines in this
repository: the "test" pipeline, for example, runs `cargo test` on every PR,
while the "deploy" pipeline builds the Rust API documentation and publishes
it to dev.materialize.com after a merge to main.

Pipelines are configured with a YAML file that lives in version control,
meaning the build configuration can be versioned alongside the code it builds.
Within this folder, each subdirectory corresponds to one pipeline.

To isolate the build environment, each pipeline runs in a bespoke Docker
container. See [builder/README.md](./builder/README.md) for instructions on
updating the image.

Note that more complicated pipelines use [Docker Compose] to manage spinning up
other services, like ZooKeeper.

## Controlling CI for a pull request

By default a PR push runs the "test" pipeline, trimmed to the steps whose inputs
have changed relative to `main`. You can adjust what runs by adding labels to
the PR. Labels are read by `mkpipeline.py` when the pipeline is generated, so a
label change takes effect on the next push.

If the PR changes the test code of Nightly steps, the test build also runs those
steps in Nightly and fails if they fail. These runs use a Buildkite branch with
the suffix `-auto`, so you can trigger a manual Nightly on the PR branch at any
time. A newer automatic run still supersedes an older one on the same PR. Steps
that run only on `main` and release branches are left out.

* `ci-nightly`: also run the "nightly" pipeline on each push, without waiting
  for it, instead of the blocking Nightly steps above. Nightly is trimmed
  to the steps whose inputs changed, the same way the test pipeline is. Running
  all of Nightly on every push would be too much. Only Nightly builds triggered
  this way are trimmed. Scheduled builds, release builds, and runs triggered
  manually from the trigger page still run everything. Only steps that declare
  `inputs` (or build mzbuild images) take part in a PR-triggered nightly. A
  command-only step without inputs is trimmed out and will not run, so labeling a
  PR to exercise such a step has no effect.
* `ci-no-nightly`: don't trigger Nightly, neither the automatic run for changed
  Nightly test code nor the `ci-nightly` run. Every push reruns the automatic
  Nightly steps, so this saves the rerun once they passed on an earlier push.
  The PR stays mergeable, so only set it when Nightly coverage is not needed.
* `ci-antithesis`: also build the x86_64 images that the `test/antithesis`
  harness runs, instrumented for Antithesis, and push them to its registry.
* `ci-no-trim`: disable input-based trimming, so the full test pipeline runs.
* `ci-no-test`: skip the test steps. The build still runs, but `mkpipeline.py`
  exits non-zero so the build is red and the PR cannot be merged without tests.
* `ci-no-build`: skip the build, which implies skipping the tests, and exit
  non-zero so the PR cannot be merged without a build.

`ci-no-test` and `ci-no-build` deliberately make the build red. They are for
iterating quickly while keeping the PR unmergeable until the label is removed,
not for landing changes. The reduced pipeline is still uploaded before the
failure, so any steps that do run give feedback.

When labels conflict, `ci-no-build` wins and skips everything, including any
Nightly trigger. `ci-no-nightly` wins over `ci-nightly`. `ci-no-test` leaves the
asynchronous Nightly trigger in place, so combining it with `ci-nightly` still
fires Nightly even though the test steps are skipped. `ci-no-trim` applies only
to the test pipeline. A `ci-nightly` run is always trimmed regardless.

## Build agents

Buildkite ships a CloudFormation template that automatically scales build agent
instances on AWS, called the "Elastic CI Stack". The best source of information
is the documentation in the repository's README, at
<https://github.com/buildkite/elastic-ci-stack-for-aws>.

At the time of writing, we use EC2's c5.2xlarge instances, which have 8 vCPUs
(i.e., hyperthreads) and 16GB of memory. These instances cost approximately $250
per month, so the stack is configured to downscale aggressively.

We run two CloudFormation stacks, "buildkite" and "buildkite-builders." At the
time of writing, the builders stack is configured to run a minimum of one agent
and a maximum of two agents, though we may need to adjust this in the future.
Pipelines are written so that the builders stack is used to run `cargo build`,
then immediately farm the resulting binaries out to agents on the other stack.
That way agents in the builder stack have a warm Cargo and Docker cache, and
will typically build much faster because they don't need to recompile all
dependencies.

Note that most of these Docker images don't contain debug symbols, which can
make debugging CI failures quite challenging, as backtraces won't contain
function names, only program counters. (The debug symbols are too large to ship
to Docker Hub; the `ci-test` image would generate several gigabytes of debug
symbols!) Whenever possible, try to reproduce the CI failure locally to get a
real backtrace.

Build agents sometimes become corrupted and start failing all builds assigned to
them (e.g., because they run out of disk space). If this happens, you can
navigate to the build agent page in the navigation bar, find the affected agent,
and press the "Stop agent" button to terminate the agent. A new agent will spin
up automatically within a minute or two to replace the stopped agent, so feel
free to be aggressive with stopping agents. You can determine which agent ran a
given build job under the "Timeline" tab, listed above the build job's log
output.

## macOS agent

We run two macOS agents on Buildkite, via [MacStadium], to produce our macOS
binaries. These agents are manually configured. Ask @testing for access if you
need it.

The basic configuration is as follows:

```shell
% brew install buildkite/buildkite/buildkite-agent
# On M1: /opt/homebrew/etc/buildkite-agent/buildkite-agent.cfg
% vim /usr/local/etc/buildkite-agent/buildkite-agent.cfg
tags="queue=mac,queue=mac-{x86_64|aarch64}"
name="mac-X"
<otherwise edit to match config above>
% brew install cmake postgresql python3 [other materialize dependencies...]
% curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
# On M1: /opt/homebrew/etc/buildkite-agent/hooks/environment
% cat /usr/local/etc/buildkite-agent/hooks/environment
export AWS_ACCESS_KEY_ID=<redacted>
export AWS_SECRET_ACCESS_KEY=<redacted>
export PATH=$HOME/.cargo/bin:$PATH
% brew services start buildkite-agent
```

To reduce the frequency of issues due to disk space being full, we
clear the Rust target directories every week at midnight Sunday morning.
Create the following script at `~/Library/Scripts/clean-target.sh`:

```bash
#!/usr/bin/env bash
name="mac-1" # mac-2 on ARM
rm -rf /opt/builds/$name/materialize/{tests,deploy}/target
```

And the following file at `~/Library/LaunchAgents/com.materialize.clean-target.plist`:

```xml
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
    <key>Label</key>
    <string>com.materialize.clean-target</string>
    <key>Program</key>
    <string>/Users/administrator/Library/Scripts/clean-target.sh</string>
    <key>StartCalendarInterval</key>
    <dict>
        <key>Weekday</key>
        <integer>0</integer>
        <key>Hour</key>
        <integer>0</integer>
        <key>Minute</key>
        <integer>0</integer>
    </dict>
</dict>
</plist>
```

Then execute the following commands:

```shell
chmod u+x ~/Library/Scripts/clean-target.sh
# This needs a `launchctl unload` first, if you're iterating and
# it's already loaded. Otherwise it will fail with an obscure error.
launchctl load ~/Library/LaunchAgents/com.materialize.clean-target.plist
launchctl enable user/`id -u`/com.materialize.clean-target
```

Our goal is to build binaries that will run on the last three macOS versions on
both Intel and ARM machines. This matches the versions that Homebrew supports.
That means building the binaries on a machine running the oldest version of
macOS that we intend to support. (macOS is backwards compatible but not forwards
compatible: binaries built on a newer version of macOS will not run on any older
versions of macOS.) Note that at the moment the earliest version of macOS that
supports ARM is macOS 11, so ARM binaries don't yet work on the three most
recent macOS versions.

The agent runs as the default MacStadium `administrator` user, since there isn't
an easy way to isolate builds on macOS.

### DNS resolvers

Checkout on `mac-2` intermittently failed with
`fatal: unable to access 'https://github.com/MaterializeInc/materialize.git/':
Could not resolve host: github.com` (exit status 128), which retries do not ride
out because an outage outlasts the three attempts. At the time its resolvers were
set by hand with MacStadium's own servers first. They are the suspected cause,
but that is not confirmed. `mac-2` now uses public resolvers, with Google as
primary and Cloudflare as the fallback:

```shell
% networksetup -getdnsservers Ethernet
8.8.8.8
8.8.4.4
1.1.1.1
1.0.0.1
```

To set it, or to restore it after a network reset:

```shell
% sudo networksetup -setdnsservers Ethernet 8.8.8.8 8.8.4.4 1.1.1.1 1.0.0.1
% sudo dscacheutil -flushcache; sudo killall -HUP mDNSResponder
```

On macOS `/etc/resolv.conf` is generated, so edit DNS with `networksetup`, not
by writing that file. The previous setting on `mac-2` was
`207.254.72.253 207.254.72.254 8.8.8.8` (changed 2026-10-09); the first two are
MacStadium addresses.

## Agent security

Unlike builds on a CI platform where hardware is provided, like Travis CI or
Github Actions, our build runners are not hardened against malicious code. This
is problematic for accepting third-party pull requests, which could modify the
build scripts to do all manner of devious things to our infrastructure.

Note that *any* solution that involves running third-party code on our
infrastructure without human validation is unacceptable. We simply do not have
the security expertise in house to have confidence in any sandboxing setup.

The approach taken is to ensure that only "safe" builds are run, where a safe
build is any build that is triggered by a trusted user (i.e., a Materialize
employee or trusted collaborator). A build is safe if:

  * It is triggered from the Buildkite API or UI, as only trusted users have
    access to the Buildkite API or UI.
  * It is triggered by a webhook and:
    * The build branch is an origin branch, as only trusted users can push to
      origin.
    * The build branch is from a fork of the repository, but the fork is owned
      by a GitHub user who is part of the `build-authorized` team.

Unsafe builds are then builds that are automatically triggered by a webhook on a
fork of the repository where the fork's owner is not part of the
`build-authorized` team.

Trusted users should be added to the `build-authorized` team on GitHub and
to the Buildkite organization. Untrusted users must be given access to neither.

These safety checks are performed by a shell script in the `env` file in the
secrets bucket. This `env` file is downloaded and run before every step in every
pipeline on every agent managed by the auto-scaling CloudFormation template.
Keep in mind that standalone agents, like the macOS agent, do not download this
`env` file and therefore should never be used to run untrusted code.

Once a trusted user determines that an untrusted PR contains no malicious code,
the trusted user can press the "Rebuild" button from the Buildkite UI to trigger
a build. This process will need to be repeated whenever new code is pushed to
the PR.

## Deployment

Binary tarballs are deployed to an S3 bucket accessible at
https://binaries.materialize.com. If you're a Materialize developer,
see https://dev.materialize.com for the specific links.

A [ready-to-use materialized image][materialized-docker] is also shipped to
Docker Hub. Unlike the intra-build Docker image, this image contains debug
symbols.

## DNS

The VPC in which agents are launched has a private Route 53 hosted zone,
`internal.mtrlz.dev`. Records are not accessible outside of instances launched
into the VPC.

## Debugging build agents

I propose the following corollary to Murphy's law:

  > Anything that can go wrong will only go wrong in CI.

It follows that one will frequently need to SSH into build agents to diagnose
bugs that only occur in CI. Unfortunately, per our security policies, only
infrastructure administrators have access to our running CI agents.

What you can do instead is spin up a scratch EC2 instance based on the same AMI
as CI. Run this command from your PR that is failing on CI:

```
$ bin/scratch create <<EOF
{
    "name": "ci-agent-alike",
    "instance_type": "c5.2xlarge",
    "ami": "ami-00abe272e96e4c11e",
    "ami_user": "ec2-user",
    "size_gb": 200
}
EOF
Launched instances:
+-------------------------+---------------------+-------------------+--------------------+-------------------------+---------------------+---------+
|           Name          |     Instance ID     | Public IP Address | Private IP Address |       Launched By       |     Delete After    |  State  |
+-------------------------+---------------------+-------------------+--------------------+-------------------------+---------------------+---------+
| dd5ef155-ci-agent-alike | i-0b03bb914c74f9e69 |     3.17.4.234    |     10.1.27.14     | benesch@materialize.com | 2022-01-03 19:30:23 | running |
+-------------------------+---------------------+-------------------+--------------------+-------------------------+---------------------+---------+
```

<small>* You may need to update the instance type and AMI above as we upgrade our Buildkite agents. The latest Buildkite AMI is available [here][elastic-yml] under
the `AWSRegion2AMI` heading. Use the AMI for `us-east-1` and `linuxamd64`.</small>

This will create an EC2 instance that looks like a CI agent and push your local
copy of the repository to it. You can SSH in to the agent using the instance ID
printed by the previous command and run the CI job that is failing.

Every CI job is a combination of an mzcompose "composition" and a "workflow". A
composition is the name of a directory containing a mzcompose.py file. A
workflow is the name of a service or Python function to run within the
composition. You can see the definition of each CI job in
[ci/test/pipeline.template.yml](./test/pipeline.template.yml). To invoke a
workflow manually, you run `bin/mzcompose --find COMPOSITION run WORKFLOW`.

For example, here's how you'd run the testdrive job on the EC2 instance:

```
bin/scratch ssh INSTANCE-ID
cd materialize
bin/mzcompose --find testdrive run default
```

If the test fails like it did in CI, you're set! You now have a reliable way to
reproduce the problem. When you're done debugging, be sure to spin down the
instance:

```
bin/scratch destroy INSTANCE-ID
```

### Serious heisenbugs

If you're unable to reproduce the bug on a CI-alike agent, you'll need to enlist
the help of someone on the infrastructure team who can SSH into an actual
running CI agent.

You can even attach GDB to a running Rust test binary, with a bit of elbow
grease.

You'll need the ID of the container in which the faulty process is running and
the exact version of the image it's running. The goal is to launch a new
container with "ptrace" capabilities into the same PID and network namespace,
so that you can attach GDB to the process. If you attempt to GDB directly from
the host, GDB will get confused because userspace differs, and the userspace
libraries that the binary claims to link against won't exist. If you GDB with a
`docker exec` from within the already-running container, GDB will fail to
ptrace, since CI, quite reasonably, doesn't launch containers with ptrace
capabilities.

Roughly:

```bash
# From the host.
$ docker ps
$ docker run -it \
  --pid=container:<CONTAINER-ID> --net=container:<CONTAINER-ID> \
  --cap-add sys_admin --cap-add sys_ptrace \
  --entrypoint bash \
  --rm \
  materialize/test:<YYYYMMDD-HHMMSS>

# Within the container.
$ sudo apt install gdb
$ ps ax | grep <FAULTY-PROCESS-NAME>
$ gdb -p <FAULTY-PROCESS-PID>
```

[autouseradd]: https://github.com/MaterializeInc/autouseradd
[Buildkite]: https://buildkite.com
[Docker Compose]: https://docs.docker.com/compose/
[MacStadium]: https://www.macstadium.com
[materialized-docker]: https://hub.docker.com/repository/docker/materialize/materialized
[materializer GitHub user]: https://github.com/materializer
[elastic-yml]: https://s3.amazonaws.com/buildkite-aws-stack/latest/aws-stack.yml

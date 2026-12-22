# Luxor Sandbox Go SDK

Go client for [Luxor Sandbox](https://luxor.ai/docs/sandbox/sdk) on Luxor Agent Cloud (`tenki.sandbox.v1.SandboxService`).

## Install

```bash
go get go.luxor.ai/sandbox
```

```go
import "go.luxor.ai/sandbox"
```

> Versions before 1.5.0 were published as `github.com/LuxorLabs/tenki-sdk-go/sandbox`, and
> builds pinned to them keep working. 1.5.0 and later are published only as
> `go.luxor.ai/sandbox`, so update the import path when you upgrade.

## Streaming without retaining output

Set `RunOptions{StreamOnly: true}` on `session.Command(...).Stream(ctx)` to receive stdout and stderr chunks without copying them into `Result`.
Drain both `handle.Stdout` and `handle.Stderr` concurrently before waiting for completion.
`handle.Wait()` still returns exit status, timing, and disk metadata, with empty stdout and stderr.
The default remains output collection, including `Command.Exec`.
Set `RunOptions{MaxOutputBytes: n}` to keep only the first `n` bytes of each of stdout and stderr in `Result`; the rest is still read and streamed, and `Result.StdoutTruncated` / `Result.StderrTruncated` report dropped output.
A negative value returns `ErrInvalidArgument` before the command runs.

## Releasing a session handle

Call `session.Release()` after finishing active commands to stop credential renewal and free this handle's local data-plane connection while the sandbox keeps running.
Release is idempotent and safe to call concurrently.
The released handle cannot start new data-plane operations; use `client.Get(ctx, sessionID)` to obtain another handle.
`session.Close(ctx)` remains an explicit termination request, including after release.
Release does not close the shared SDK client.

## Quickstart

More runnable snippets live under `examples/`.

### Zero-config (env vars)

```bash
export LUXOR_API_KEY=lx_your_api_key
# Optional: LUXOR_API_URL=https://api.luxor.ai (TENKI_API_KEY and TENKI_API_URL are still read)
```

```go
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"go.luxor.ai/sandbox"
)

func main() {
	ctx := context.Background()

	client, err := sandbox.New()
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	// create waits by default: the server holds the response until the sandbox
	// is RUNNING with data-plane access primed, so it is exec-ready on return.
	session, err := client.Create(ctx, sandbox.WithWaitTimeout(2*time.Minute))
	if err != nil {
		log.Fatal(err)
	}
	defer session.Close(ctx)

	result, err := session.Exec(
		ctx,
		"echo",
		sandbox.WithArgs("hello"),
		sandbox.WithTimeout(5*time.Second),
	)
	if err != nil {
		log.Fatal(err)
	}

	fmt.Printf("status=%s exit=%d stdout=%s\n", result.Status, result.ExitCode, string(result.Stdout))
}
```

### Explicit config

```go
client, err := sandbox.New(
	sandbox.WithAuthToken("lx_your_api_key"),
	sandbox.WithBaseURL("https://api.luxor.ai"),
	sandbox.WithHTTPTimeout(10*time.Second),
)
```

Creation warnings are retained on `session.Warnings` and emitted to stderr by default.
Replace or suppress emission with `WithWarningHandler`:

```go
client, err := sandbox.New(
	sandbox.WithWarningHandler(func(warning sandbox.SandboxWarning) {
		log.Printf("sandbox warning [%s]: %s", warning.Code, warning.Message)
	}),
)
```

When `WithSticky()` and `WithMaxDuration(...)` are both supplied, sticky takes precedence and the requested duration is discarded.
The returned session contains `STICKY_OVERRIDES_MAX_DURATION`.
Sticky disables automatic idle pause and remains enabled across manual pause and resume.

Without `WithMaxDuration`, a session times out 30 minutes after creation; activity does not extend it.
`WithMaxDuration`, and `WithSetMaxDuration` with sticky set to false, are capped at 24 hours and return `MAX_DURATION_CAPPED`.
One `session.Extend` call adds at most 24 hours; a longer request is truncated without a warning.
`session.Extend` can be called repeatedly; total lifetime is not capped.
At timeout, a used session is paused and kept for its pause retention; a never-used or tailnet-attached session is terminated.

### Tailnet attachment

Wrap a direct auth key so normal string and debug formatting redact it.
`WaitForOnline` keeps the session in creation until Luxor verifies the registered node.

```go
session, err := client.Create(ctx, sandbox.WithTailnet(sandbox.TailnetAttachment{
	AuthKey:       sandbox.NewTailnetAuthKey(os.Getenv("TAILNET_AUTH_KEY")),
	Tags:          []string{"tag:sandbox"},
	ExposePorts:   []uint32{3000},
	ExposedPorts: []sandbox.TailnetPort{{Port: 6081, Protocol: "udp"}},
	AcceptRoutes:  true,
	WaitForOnline: true,
}))
if err != nil {
	return err
}
fmt.Println(session.TailnetStatus.State, session.TailnetStatus.FQDN)
```

The direct key is write-only and never appears in `Session`.
The server may reject options from later milestones, including wake-on-connect and recreate-on-resume.

## Configuration

Auth token resolution: `WithAuthToken()` > `LUXOR_AUTH_TOKEN` > `LUXOR_API_KEY` > `TENKI_AUTH_TOKEN` > `TENKI_API_KEY` > error.
Base URL resolution: `WithBaseURL()` > `LUXOR_API_ENDPOINT` > `LUXOR_API_URL` > `TENKI_API_ENDPOINT` > `TENKI_API_URL` > `https://api.luxor.ai`.

### Migrating to v1.0.0

Version 1.0.0 removes all deprecated Project fields, messages, and RPCs from
the generated v1 API. The protobuf package remains `tenki.sandbox.v1`; use
Workspace-scoped fields and RPCs instead.

### Migrating to v0.6.0

Version 0.6.0 removes `WithCookieName` and support for Ory session tokens and
browser cookie values. Use an `lx_` API key or service token with
`WithAuthToken`; the SDK sends it as an `Authorization: Bearer` credential.

| Env Var            | Description                                           |
| ------------------ | ----------------------------------------------------- |
| `LUXOR_AUTH_TOKEN` | Auth token fallback (API key or service token), first |
| `LUXOR_API_KEY`    | Auth token fallback (API key or service token)        |
| `LUXOR_API_URL`    | Base URL fallback                                     |
| `TENKI_AUTH_TOKEN` | Auth token fallback when no `LUXOR_*` token is set    |
| `TENKI_API_KEY`    | Auth token fallback when no `LUXOR_*` token is set    |
| `TENKI_API_URL`    | Base URL fallback when no `LUXOR_*` URL is set        |

`LUXOR_API_KEY` is only used when it starts with `lx_` or `tk_`; any other value is ignored.

Use an API key or service token (`lx_*`; `tk_*` is still accepted), sent as `Authorization: Bearer <token>`.
Workspace API keys determine Sandbox scope automatically; ordinary calls do not require a Workspace ID.

## API

### Client

- `New(opts ...Option) (*Client, error)`
- `(*Client).Create(ctx, opts ...CreateOption) (*Session, error)` — preferred: waits by default and returns a RUNNING, exec-ready session
- `(*Client).CreateAndWait(ctx, timeout, opts ...CreateOption) (*Session, error)` — deprecated; use `Create`, which already waits
- `(*Client).List(ctx, opts...) ([]*Session, error)`
- `(*Client).Get(ctx, sessionID string) (*Session, error)`
- `(*Client).WhoAmI(ctx) (*Identity, error)`
- `(*Client).GetUsage(ctx) ([]WorkspaceUsageLimit, error)` — current usage against the Workspace's limits; see [Usage and limits](#usage-and-limits)
- `(*Client).GetBaseImageDefaults(ctx, workspaceID string) (*BaseImageDefaults, error)` — the base a sandbox or template gets when it names none; see [Default base](#default-base)
- `(*Client).Close() error`

### Session

- `(*Session).Exec(ctx, command string, opts ...ExecOption) (*Result, error)`
- `(*Session).WriteFile(ctx, path string, data []byte) error`
- `(*Session).ReadFile(ctx, path string) ([]byte, error)`
- `(*Session).WaitReady(ctx, timeout) error` — alternative wait for sessions obtained via `Get`/`List`; `Create` already returns ready sessions by default
- `(*Session).Pause(ctx) error`
- `(*Session).PauseAsync(ctx) error`
- `(*Session).WaitPaused(ctx, timeout) error` - waits for durable pause completion; pass a non-positive timeout to wait until `ctx` is canceled
- `(*Session).Resume(ctx) error` - returns once the session is `RUNNING`; retries `ErrUnavailable` rejections, such as a paused source still being torn down, for up to 60s
- `(*Session).ResumeAsync(ctx) error` - retries `ErrUnavailable` rejections like `Resume`
- `(*Session).WaitResumed(ctx, timeout) error`
- `(*Session).Close(ctx) error`

### Durable pause

`Pause` returns once the session is `PAUSED`: the memory checkpoint is on the host and the RBD rootfs image is finalized.
Ceph and R2 replication continue in the background after it returns.
It sends an asynchronous pause request and polls for `PAUSED` for up to 180s or until `ctx` ends, so no RPC is held open while the pause settles.
It returns `ErrPauseFailed` if a verified rollback restores `RUNNING`.
`PauseAsync` returns after the service durably accepts the request and moves the session to `PAUSING` on a node that supports asynchronous pause.
Acceptance does not mean the VM has stopped, so call `WaitPaused` before resuming or relying on the checkpoint.
It returns when the session reaches `PAUSED`, returns `ErrPauseFailed` if a verified rollback restores `RUNNING`, and respects context cancellation.

```go
if err := session.PauseAsync(ctx); err != nil {
	return err
}
if err := session.WaitPaused(ctx, 0); err != nil {
	return err
}
```

A `LOCAL_READY` pause snapshot resumes on the host that captured it.
`DURABLE_CEPH` snapshots can resume on a capability-matched host in the same datacenter while R2 replication continues.
`DURABLE` snapshots are portable to eligible hosts.

`Snapshot.DurabilityState` reports which of these a snapshot has reached, and `Snapshot.PropagationError` holds the last upload error.
`(*Client).WaitForSnapshotDurable(ctx, snapshotID)` returns once it is `DURABLE`.
It returns `ErrSnapshotNotDurable` if the upload ends without getting there, such as a `DURABLE_CEPH` snapshot with a `PropagationError`.
It returns `ErrSnapshotFailed` if the snapshot itself failed, and `ErrSnapshotNotFound` if it was deleted.

### Resume

`Resume` returns once the session is `RUNNING`, so the next call can use it right away.
It returns an error matching `ErrResumeFailed`, carrying the restore error, if the session falls back to `PAUSED`.
If `ctx`'s deadline passes first, it returns `ErrResumeWaitTimeout`; the resume may still land, so call `WaitResumed` to keep waiting.
Calling `Resume` on a session that is already `RESUMING` joins that resume instead of failing.
`ResumeAsync` returns once the service accepts the resume, usually with the session in `RESUMING`.
Call `WaitResumed` before running commands.
It returns at `RUNNING`, returns `ErrResumeFailed` if the resume fails, returns `ErrResumeWaitTimeout` after `timeout`, and respects context cancellation.

```go
if err := session.ResumeAsync(ctx); err != nil {
	return err
}
if err := session.WaitResumed(ctx, 3*time.Minute); err != nil {
	return err
}
```

### What survives a pause

Pause captures the VM's full memory, not only its disk: a resumed session is the
same running machine, not a reboot. Processes keep their PIDs and their in-memory
state, and the guest clock stops for the duration of the pause.

`/tmp` is cleared across a pause. Keep durable state under `/home/tenki`, which
is preserved.

The kernel boot ID (`/proc/sys/kernel/random/boot_id`) changes on every resume,
so it can't tell a resume from a restart. Memory-backed paths such as `/dev/shm`
survive a pause but not a restart, so a token written there can.

While a session is paused it serves no traffic: preview requests return `404`
until it resumes. The client connection itself is not dropped — a held
keep-alive connection returns `200` again after resume — so treat a paused
session as unavailable rather than disconnected.

SSH is different: a held transport fails on use while paused and does not
recover after resume, so reconnect rather than retry on it. A fresh
connection succeeds as soon as the session is `RUNNING` again.

```go
sh := func(line string) (*sandbox.Result, error) {
	return session.Exec(ctx, "bash", sandbox.WithArgs("-lc", line))
}

sh("echo hello > ~/marker")
sh("setsid nohup sleep 3600 >/dev/null 2>&1 </dev/null &")
pid, _ := sh("pgrep -n sleep")

if err := session.Pause(ctx); err != nil {
	return err
}
if err := session.Resume(ctx); err != nil {
	return err
}

marker, _ := sh("cat ~/marker")
alive, _ := sh("kill -0 " + pid.StdoutString() + " && echo alive")

fmt.Println(marker.StdoutString()) // "hello" - the marker file survived
fmt.Println(alive.StdoutString())  // "alive" - same process, same memory
```

### Process control

- `(*Session).Command(argv []string, opts ...RunOptions) *Command`
- `(*Command).Exec(ctx) (*Result, error)` — buffered; blocks until the process exits
- `(*Command).Stream(ctx) (*RunHandle, error)` — live handle; blocks until the process has started
- `(*RunHandle).Signal(os.Signal) error` / `(*RunHandle).Kill() error` — enqueue a signal frame; both return once it is sent, **not** when the process has exited
- `(*RunHandle).Wait() (*Result, error)` — blocks until the process is actually dead

```go
proc, _ := sess.Command([]string{"sleep", "3600"}).Stream(ctx)
_ = proc.Signal(syscall.SIGTERM) // returns once the frame is sent
res, _ := proc.Wait()            // returns once the process has exited
// res.Status == CommandStatusFailed, res.ExitCode == -1
```

Unlike the Python and TypeScript SDKs, Go's `Result` does not expose which
signal terminated the process — the wire value is only used to derive `Status`.

`Kill()` always sends SIGKILL — use `Signal(syscall.SIGTERM)` for a graceful
stop. Only SIGKILL, SIGTERM, SIGINT, SIGHUP, SIGUSR1 and SIGUSR2 reach the
guest; **any other `os.Signal` is silently sent as SIGTERM**, so a
`Signal(syscall.SIGQUIT)` stops the process gracefully rather than failing.
Signalling after the process has exited is best-effort: it usually returns a
stream error, but a caller must not rely on getting one. `Wait()` delivers its
result once, so call it from a single goroutine only.

Process lifetime is bound to the Run stream, not to the handle. Once that stream
tears down — you cancel the `ctx` you passed to `Stream`, the connection breaks,
or the edge times the idle connection out (~30s) — the platform sends SIGTERM,
escalates to SIGKILL after 5s and reaps within 10s.

Dropping the handle does **not** tear the stream down on its own: `RunHandle` has
no `Close`, and the request side is closed only after an exit frame or a stream
error. An abandoned process can keep running, and one that keeps writing output
keeps its own stream alive indefinitely. To stop a process, cancel the context or
signal it and `Wait()`. There is no reattach.

### Running as another user

Commands run as the session user. Set `WithUser` (or `RunOptions.User`) to run one as another guest
account: the guest resolves the name in its own account database and runs the
command with that account's uid, groups, `HOME`, `USER` and `LOGNAME`, so
`WithUser("root")` gets uid 0 with full capabilities. A name the guest does not have
fails the command instead of falling back to the session user, and a sandbox
whose host or guest agent predates it refuses the command
instead of running it as the session user. The command starts in the sandbox workdir unless
you pass `WithDir`, as any command does, and a directory the account cannot enter fails the command.
`WithPrivileged()` / `RunOptions.Privileged` instead runs as root with the session user's environment; prefer `WithUser("root")` unless you need that.

```go
res, err := sess.Exec(ctx, "sh", sandbox.WithArgs("-lc", "id -u && apt-get install -y jq"), sandbox.WithUser("root"))
```

File calls take the same user: `WithUser` (`ListOptions.User` for `List`) on a read, write, their streams, stat, mkdir, remove or list
acts with that account's exact permissions, so it reaches whatever the account can and nothing more, and files it
creates are owned by it. Relative paths resolve against the sandbox workdir. Replacing an existing file needs write
permission on that file and keeps its permission bits; writes never follow a final symlink and never set setuid,
setgid or sticky bits. A sandbox whose host or guest agent predates it refuses the call before sending it.

```go
err := sess.WriteFile(ctx, "/home/alice/notes.txt", []byte("hi"), sandbox.WithUser("alice"))
```

### Session Git scope

- `session.Git.Clone(ctx, repo, GitCloneParams)`
- `session.Git.Checkout(ctx, ref, GitCheckoutParams)`
- `session.Git.Diff(ctx, GitDiffParams)`
- `session.Git.Log(ctx, GitLogParams)`
- `session.Git.FetchPR(ctx, prNum, GitFetchPRParams)`

### Disk space

The root disk defaults to 5 GiB and holds the base image as well as your work, so a fresh
sandbox already reports around 56% used. It is fixed at create time and cannot be grown in
place — pass `WithDiskSizeGB` (5–100) to `Create` if you need more.

Every `Result` carries `Disk`. `result.Disk.Exhausted()` reports whether the sandbox ran
out of space at any point during the command — check it even when the command exited 0, since
npm reports `ENOSPC` as a warning and still exits successfully with a broken install.

### Volumes

- `(*Client).CreateVolume(ctx, opts ...CreateVolumeOption) (*Volume, error)`
- `(*Client).GetVolume(ctx, volumeID) (*Volume, error)`
- `(*Client).ListVolumes(ctx, opts...) ([]*Volume, error)`
- `(*Client).ResizeVolume(ctx, volumeID, newSizeBytes) (*Volume, error)`
- `(*Client).DeleteVolume(ctx, volumeID) error`
- `(*Session).AttachVolume(ctx, volumeID, mountPath, opts ...VolumeOption) error`
- `(*Session).DetachVolume(ctx, volumeID) error`

### Snapshots

- `(*Client).CreateSnapshot(ctx, sessionID, name, expiresAt) (*Snapshot, error)`
- `(*Client).GetSnapshot(ctx, snapshotID) (*Snapshot, error)`
- `(*Client).ListSnapshots(ctx, opts...) ([]*Snapshot, error)`
- `(*Client).DeleteSnapshot(ctx, snapshotID) (*Snapshot, error)`
- `(*Client).WaitSnapshotReady(ctx, snapshotID, timeout) (*Snapshot, error)`
- `(*Session).Snapshot(ctx, SnapshotOptions) (*Snapshot, error)` - snapshot this session and wait until it is `READY`; set `NoWait` to return as soon as the create is accepted, while the snapshot is still `CREATING`, or `WaitTimeout` to bound the wait (`DefaultSnapshotCreateTimeout` when it is not positive)
- `(*Session).Fork(ctx, ForkOptions) ([]*Session, error)`

### Forking a session

`Fork` snapshots a running session and starts new sessions that continue from its memory and disk while the source keeps running.
Each child inherits the source's size, network policy, lifetime settings and tags, and carries `fork_of_session_id` and `fork_snapshot_id` metadata.
`Count` accepts 1 to 10; zero means 1.
Children are named `<NamePrefix>-1` to `<NamePrefix>-N`, and an empty prefix derives one from the source name.
`Wait` returns once every child is `RUNNING`.

```go
children, err := session.Fork(ctx, sandbox.ForkOptions{Count: 3, NamePrefix: "trial", Wait: true})
var forkErr *sandbox.ForkFailedError
if errors.As(err, &forkErr) {
	// forkErr.Sessions were created before the failure and keep running.
	log.Printf("fork stopped after %d children from snapshot %s: %v", len(forkErr.Sessions), forkErr.SnapshotID, forkErr.Err)
}
```

The fork snapshot is a regular snapshot that counts toward snapshot storage.
A session with attached volumes cannot be forked, because the children would need the source's volume images and only the source can use them.
Detach the volumes first.
Delete it once every session started from it has terminated.

### Templates

- `(*Client).CreateTemplate(ctx, opts ...TemplateOption) (*Template, error)`
- `(*Client).GetTemplate(ctx, templateID) (*Template, error)`
- `(*Client).ListTemplates(ctx, opts...) ([]*Template, error)`
- `(*Client).UpdateTemplate(ctx, templateID, opts ...TemplateOption) (*Template, error)`
- `(*Client).DeleteTemplate(ctx, templateID) (*Template, error)`
- `(*Client).BuildTemplate(ctx, templateID) (*TemplateBuild, error)`
- `(*Client).WaitForTemplateBuild(ctx, buildID) (*TemplateBuild, error)`

Templates use the workspace's default base unless `FromBaseImage` is set: `NewTemplateSpec()` sends no `specVersion`
and no base, and the server fills in both. `FromBaseImage(sandbox.BaseImageV2)` asks for base v2; the server picks its image
and spec version and decides which bases the workspace may use. Leave `Workdir` unset to get the base's default
checkout directory for a Git context. With `FromBaseImage`, leave `SpecVersion` unset. A child of a template or snapshot
takes its parent's spec version.

#### Local build context

Without `WithGitContext`, `Copy` sources are read from the current directory. `WithLocalContext(LocalContext{Dir, Paths, Ignore})`
picks another directory, and only the copied paths are uploaded, minus anything matched by the directory's
`.dockerignore`, `.luxorignore` or `Ignore` rules. A workspace reuses an uploaded archive by its SHA-256 digest. Different SDKs can produce different archives for the same files and upload them separately.
`UploadTemplateContext` uploads ahead of time and `WithUploadedContext(sha256)` reuses the result.

```go
spec := sandbox.NewTemplateSpec().FromContainerImage("node:22").Copy("./app", "/app")
tmpl, err := client.CreateTemplate(ctx, sandbox.WithTemplateName("node-app"), sandbox.WithTemplateSpec(spec))
```

#### Container images

`TemplateSpec.FromContainerImage(ref, ContainerImageOptions{Platform, User, Env, Credential})` bases a template on a
public OCI image such as `ubuntu:24.04` or `python:3.12-slim` (`FromImage` keeps selecting a Luxor image).
Only `linux/amd64` is supported. Steps, exec and the start command run as the image's `USER` (or `User`)
with its `ENV` and `WORKDIR`; `Env` adds variables to that environment, like a Dockerfile `ENV` (`RuntimeEnv` reaches
only the start command). `StartFromImage()` runs its `ENTRYPOINT` and `CMD`. A Git context is optional.

`Credential` selects the registry credential for a private image. If you specify one, the build fails when the registry rejects it.
Without an explicit selection, Luxor tries the workspace's only matching credential when resolving the image. If the registry rejects it, Luxor retries anonymously and records a warning.
When several credentials match, Luxor tries an anonymous pull. If the registry denies access, Luxor reports `IMAGE_REGISTRY_CREDENTIAL_AMBIGUOUS`. Check the repository name as well as the credential. Some registries also deny access to missing repositories.
The builder uses the credential selected during resolution. If it is later deleted or rejected, the build fails.

```go
spec := sandbox.NewTemplateSpec().FromContainerImage("ubuntu:24.04").Run("apt-get update && apt-get install -y curl")
tmpl, err := client.CreateTemplate(ctx, sandbox.WithTemplateName("ubuntu-curl"), sandbox.WithTemplateSpec(spec))
if err != nil {
	log.Fatal(err)
}
build, err := client.BuildTemplate(ctx, tmpl.ID, sandbox.WithWaitForCompletion(true))
var imageErr *sandbox.ContainerImageError
if errors.As(err, &imageErr) {
	log.Fatalf("%s (%s)", imageErr.Message, imageErr.Code) // e.g. errors.Is(err, sandbox.ErrContainerImagePullFailed)
} else if err != nil {
	log.Fatal(err)
}
fmt.Println(build.Provenance.ContainerImageDigest) // sha256:... the tag resolved to
session, err := client.Create(ctx, sandbox.WithImage(build.Image))
```

A `*ContainerImageError` matches `ErrTemplateBuildFailed` and one of `ErrContainerImageUnsupported` (no shell,
not linux/amd64, unsupported manifest or layer), `ErrContainerImageTooLarge` (over the image size limit or the
template disk) or `ErrContainerImagePullFailed` (not found, unauthorized, blocked registry, digest mismatch).
`Build` is set, and the error also unwraps to `*TemplateBuildFailedError`, when the build had started; a registry
outage returns the retryable `ErrUnavailable`.

#### Dockerfiles

If the Dockerfile cannot be read, `FromDockerfile` retains the error on the spec. Call `Validate()` to get a `TemplateSpecValidationError` immediately. Create and update also validate the spec before submitting it.

`TemplateSpec.FromDockerfile(pathOrContent, DockerfileOptions{Context, BuildArgs, Credential})` builds a template from a
single-stage Dockerfile, given as a path or as its text. `FROM` becomes the container image base; `RUN`, `COPY`,
`ADD` and `WORKDIR` run in order with the `USER`, `ENV` and `SHELL` in effect at their line; `CMD` or `ENTRYPOINT`
becomes the start command. When the Dockerfile has `COPY` or `ADD`, `Context` (default: the Dockerfile's directory)
is uploaded honouring `.dockerignore`. `BuildArgs` set `ARG` values and are stored with the template, so pass secrets
with `WithBuildSecrets`, which `RUN` sees as environment variables. `Credential` names the registry credential to pull
a private `FROM` image with, as for `FromContainerImage`. Instructions that cannot be translated
(multi-stage builds, `ADD <url>`, `ONBUILD`, `HEALTHCHECK`, `RUN --mount`) are rejected with their line number;
`EXPOSE`, `LABEL`, `VOLUME` and `STOPSIGNAL` are ignored with a warning.

JSON preserves the Dockerfile text and any uploaded archive digest. Local paths stay on this machine. After importing a spec that uses `COPY` or `ADD`, use `WithLocalContext` to select a directory or `WithUploadedContext` to attach an archive if the spec has no digest.

```go
spec := sandbox.NewTemplateSpec().FromDockerfile("./Dockerfile", sandbox.DockerfileOptions{
	BuildArgs: map[string]string{"NODE_VERSION": "22"},
})
tmpl, err := client.CreateTemplate(ctx, sandbox.WithTemplateName("web"), sandbox.WithTemplateSpec(spec))
if err != nil {
	log.Fatal(err)
}
build, err := client.BuildTemplate(ctx, tmpl.ID,
	sandbox.WithBuildSecrets(map[string]string{"NPM_TOKEN": token}), sandbox.WithWaitForCompletion(true))
```

### SSH

Open an interactive SSH stream to a session over the gateway. `SSHConn`
implements `io.ReadWriteCloser`.

- `(*Session).SSH(ctx, opts ...SSHOption) (*SSHConn, error)`
- `(*Client).SSH(ctx, sessionID string, opts ...SSHOption) (*SSHConn, error)`
- `WithGatewayURL(string)` - pin the gateway URL (otherwise derived from base URL)

```go
conn, err := session.SSH(ctx)
if err != nil {
	log.Fatal(err)
}
defer conn.Close()
io.Copy(os.Stdout, conn) // read sandbox output; write to conn to send input
```

### Host-port tunnels & preview URLs

Expose a port from inside the sandbox to the caller.

- `(*Session).ExposeHostPort(ctx, hostAddr string, opts ...HostPortTunnelOptions) (*HostPortTunnel, error)`
- `(*Session).HostPortTunnel(ctx, host string, port int, opts ...HostPortTunnelOptions)`
- `(*Session).ExposeHostPortResilient(ctx, hostAddr, opts ...ResilientHostPortTunnelOptions)` - auto-reconnect
- `(*ResilientHostPortTunnel).Endpoint()` - read the current address and port safely during reconnects
- `(*HostPortTunnel).Terminated() <-chan HostPortTunnelTermination` / `.Close()`

Publish a stable, browser-openable URL bound to a session port:

- `(*Client).CreatePreviewURL(ctx, slug string, sessionID *string, port *int32) (*PreviewURL, error)`
- `(*Client).BindPreviewURL(ctx, previewURLID, sessionID string, port int32)` / `UnbindPreviewURL`
- `(*Client).ListPreviewURLs(ctx)` / `GetPreviewURL` / `DeletePreviewURL`

For resilient tunnels, replace reads of `SandboxAddress` and `SandboxPort` with
`address, port := tunnel.Endpoint()`. The method returns both values from the same
connection. During reconnects and after closure it retains the last opened endpoint;
use `State()` to check availability. Ordinary `HostPortTunnel` fields are unchanged.

### Usage and limits

```go
usage, err := client.GetUsage(ctx)
if err != nil {
	return err
}
for _, limit := range usage {
	if limit.Key == "max_concurrent_vcpus" && limit.Max != nil {
		fmt.Printf("%d of %d vCPUs in use\n", limit.Current, *limit.Max)
	}
}
```

Concurrent compute is reported as `max_concurrent_vcpus` (a count) and `max_concurrent_memory` (bytes) when the
Workspace has those limits. `max_concurrent_jobs` is still returned for older clients; prefer the compute entries.
`Max` is nil when a limit is unlimited or not set.

### Default base

The server picks the base of a sandbox or template that names none from the Workspace's policy:
`GetBaseImageDefaults` returns what it resolves to, including the guest user and home directory.

```go
defaults, err := client.GetBaseImageDefaults(ctx, "") // "" uses the API key's Workspace
// defaults.BaseImageVersion is "v1" or "v2"; defaults.Warnings carries the server's notices
```

A Workspace on base v2 still accepts an explicit base v1 request, and a template on a base v1 parent keeps that
base; once base v2 is live they can carry a deprecation warning.

### Registry

Publish and share sandbox images (templates/snapshots/images).

- `(*Client).PublishRegistryImage(ctx, opts ...RegistryPublishOption) (*RegistryPublishResult, error)`
- `(*Client).ListRegistryImages(ctx, opts ...RegistryListOption)` / `GetRegistryImage` / `ResolveRegistryRef`
- `(*Client).UnpublishRegistryImage` / `DeleteRegistryImage`
- `(*Client).DeleteRegistryImageVersion(ctx, imageID, snapshotID string) (*RegistryVersionDeleteResult, error)` — delete one untagged, non-latest, unshared version
- Sharing: `ShareImage`, `RevokeRegistryShareGrant`, `ListRegistryShareGrants`,
  `UnshareRegistryImage`

## Options

### Client options

- `WithAuthToken(string)` - API key or service token
- `WithBaseURL(string)` default: `https://api.luxor.ai`
- `WithHTTPClient(*http.Client)`
- `WithHTTPTimeout(time.Duration)` default: `30s`
- `WithConnectClientOptions(...connect.ClientOption)`
- `WithWarningHandler(WarningHandler)`; pass `nil` to suppress warning emission

### Create options

- `WithName(string)`
- `WithAllowInbound(bool)` default: `true` (sent explicitly on every Create)
- `WithAllowOutbound(bool)` default: `true` (sent explicitly on every Create)
  - both are create-time settings and cannot be changed on an existing session;
    `session.InboundEnabled` / `session.OutboundEnabled` report what a session was created with
- `WithEnvs(map[string]string)` session-scoped env defaults
- `WithMaxDuration(time.Duration)`
- `WithSticky()`; overrides and discards `WithMaxDuration`
- `WithPauseRetention(time.Duration)` how long a paused session is kept resumable;
  at most the workspace's pause retention limit (also the default), larger values are rejected
- `WithCPUCores(int32)` default: `2`
- `WithMemoryMB(int32)` default: `4096`
- `WithMetadata(map[string]string)`
- `WithSSHKeys([]string)`
- `WithVolume(volumeID, mountPath, ...VolumeOption)`
- `WithSnapshot(snapshotID)` / `WithImage(image)` (mutually exclusive)
- `FromBaseImage(base)` boots from a base such as `BaseImageV2`; without it the server's default base applies. Cannot be combined with `WithSnapshot`, `WithImage` or `FromTemplateSpec`
- `WithCloneRepo(repoURL)` / `WithGitHubToken(token)`
- `WithAllowDomains(...string)` / `WithAllowCIDRs(...string)` restrict outbound access; no effect when `WithAllowOutbound(false)` is set
- `WithEgressInterceptHTTPS()` / `WithEgressHTTPRules(...EgressHTTPRule)` inspect HTTPS requests and allow only matching ones; see [Inspecting HTTPS requests](#inspecting-https-requests)
- `WithEgressPolicies(...string)` pins named workspace egress policies; see [Named egress policies](#named-egress-policies)

### Restricting outbound access

A session that may only reach PyPI:

```go
session, err := client.Create(ctx,
	sandbox.WithAllowDomains("pypi.org", "*.pypi.org", "files.pythonhosted.org"),
)
```

`WithAllowOutbound(false)` still blocks everything, regardless of `WithAllowDomains`/`WithAllowCIDRs`.
The allowlist is checked against the names the sandbox resolves, the TLS server name (SNI), and the plaintext HTTP `Host`.
`*.example.com` matches one subdomain label and `**.example.com` matches subdomains at any depth; neither matches `example.com` itself.
Connections can only reach addresses that an allowed name resolved to or that fall in an allowed CIDR; traffic to an allowed CIDR is not inspected unless the sandbox uses outbound secret injection.
UDP port 443 (HTTP/3, QUIC) is blocked for sandboxes with a domain allowlist, so clients fall back to HTTPS over TCP.
Unless the sandbox uses outbound secret injection, HTTPS is not decrypted, so another site on the same CDN as an allowed name can be reached by sending its name in the encrypted `Host` header.
Without HTTPS interception, other ports remain open to addresses an allowed name resolves to.
Read the allowlist back with `session.Egress()`.

### Restricted network

New sessions in a workspace that hasn't purchased credits can only reach a list of common developer services (package registries, Git hosting, container registries, AI model providers) on TCP ports 80, 443 and 22.
Creating one returns a `sandbox.SandboxWarningCodeRestrictedNetwork` warning, and `session.NetworkMode` is `sandbox.NetworkModeRestricted` with `session.NetworkRestrictionReason` `sandbox.NetworkRestrictionReasonNeverPurchased`; otherwise `NetworkMode` is `sandbox.NetworkModeFull`.
`WithAllowDomains` narrows that list: domains outside it are dropped, and create fails when none remain. `WithAllowCIDRs` is rejected.
`session.Egress()` still returns only the allowlist you passed.
To get full network access, purchase credits and create a new session.

### Inspecting HTTPS requests

With `WithEgressInterceptHTTPS()`, the egress proxy terminates the session's HTTPS with a managed CA the guest trusts, and a request whose `Host` differs from the TLS server name gets 421.
It requires `WithAllowDomains`.
Rules passed to `WithEgressHTTPRules` then decide which requests pass: each HTTP request must match one rule's domains, methods and path, or it gets 403 `egress_http_rule_denied`.
Domains use the allowlist grammar plus `*`, empty methods match any method, and the path is exact, a prefix, or an RE2 regex that must match the whole escaped path (the query is not matched).
Without rules, every request to an allowed domain passes.

Read-only access to package registries, plus `git clone` (but not `git push`) from GitHub:

```go
session, err := client.Create(ctx,
	sandbox.WithAllowDomains("github.com", "codeload.github.com", "pypi.org", "files.pythonhosted.org"),
	sandbox.WithEgressInterceptHTTPS(),
	sandbox.WithEgressHTTPRules(
		sandbox.EgressHTTPRule{
			Domains: []string{"github.com", "codeload.github.com", "pypi.org", "files.pythonhosted.org"},
			Methods: []string{"GET", "HEAD"},
		},
		sandbox.EgressHTTPRule{
			Domains:   []string{"github.com"},
			Methods:   []string{"POST"},
			PathRegex: `^/[^/]+/[^/]+(\.git)?/git-upload-pack$`,
		},
	),
)
```

With interception enabled, public traffic is limited to TCP 80/443 through the proxy.
Other public ports and protocols are blocked by default.
Interception speaks HTTP/1.1 only, and WebSocket upgrades get 501.
Git smart HTTP, pip, npm, cargo, Go modules and Maven all work over HTTP/1.1.
The CA is installed at `/usr/local/share/ca-certificates/tenki-egress.crt` and added to the system bundle; unless you set them, `NODE_EXTRA_CA_CERTS` points at the CA and `SSL_CERT_FILE` and `REQUESTS_CA_BUNDLE` at the system bundle.
The JVM reads none of those: for Maven or Gradle, import the CA into the JVM truststore (`keytool -importcert -cacerts -noprompt -alias tenki-egress -file /usr/local/share/ca-certificates/tenki-egress.crt`) or pass a truststore that has it through `JAVA_TOOL_OPTIONS`.

### Additional public ports

Use `WithAllowedPorts` to allow extra TCP ports with HTTPS interception enabled.
The policy accepts up to 64 ports from 1 to 65535.
Destination and workspace restrictions still apply; ports 80/443 always use the proxy, and DNS stays on the controlled resolver.
Additional ports bypass HTTP inspection, so allowing port 22 permits Git over SSH, including pushes.
Tailnet traffic and internal services keep their existing access rules.

```go
session, err := client.Create(ctx,
	sandbox.WithAllowDomains("github.com"),
	sandbox.WithEgressInterceptHTTPS(),
	sandbox.WithAllowedPorts(22),
)
```

### Named egress policies

Save a policy once per workspace, from the SDK or with `luxor sandbox egress-policies create`:

```go
policy, err := client.CreateEgressPolicy(ctx, "registries", sandbox.SessionEgressPolicy{
	AllowDomains:   []string{"github.com", "pypi.org", "files.pythonhosted.org"},
	InterceptHTTPS: true,
	HTTPRules: []sandbox.EgressHTTPRule{
		{Domains: []string{"*"}, Methods: []string{"GET", "HEAD"}},
	},
})
```

`GetEgressPolicy`, `ListEgressPolicies`, `UpdateEgressPolicy` and `DeleteEgressPolicy` take a name or ID; update and delete need the current `Revision` and fail with `Aborted` when another change landed first.
Then pin policies by name:

```go
session, err := client.Create(ctx,
	sandbox.WithEgressPolicies("registries", "github-read"),
	sandbox.WithAllowDomains("api.example.com"),
)
```

The server merges the named policies with the inline options: domains, CIDRs and additional ports are combined, HTTPS interception is on if any of them asks for it, and the HTTP rules are concatenated.
The merged policy must pass the same checks and limits as an inline one.
An unknown name fails the create with `NotFound` naming every missing policy.
The session keeps the merged copy, so editing or deleting a named policy later does not change it.
`session.Egress().PolicyNames` reads the pinned names back, and the other fields of `session.Egress()` hold the merged policy.

### Exec options

- `WithArgs(...string)`
- `WithTimeout(time.Duration)` — unbounded when unset
- `WithEnv(key, value string)`
- `WithEnvs(map[string]string)` command env overrides
- `WithMaxOutputBytes(int)` — keep at most this many bytes of each of stdout and stderr in `Result`; `WithOnOutput` still receives every chunk

### Timeouts

Commands are unbounded by default. `WithTimeout` sends the budget to the
guest-agent, which enforces it: on expiry it signals the process (`SIGTERM`,
escalating to `SIGKILL`) and reports the run as timed out.

A timeout is **not** a Go error — it comes back as an ordinary result with
`CommandStatusTimedOut`, carrying the output captured before the budget expired:

```go
result, err := session.Exec(ctx, "bash",
	sandbox.WithArgs("-lc", "npm ci"),
	sandbox.WithTimeout(2*time.Minute),
)
if err != nil {
	return err // transport or session failure, not a timeout
}
if result.Status.IsTimedOut() {
	// result.Reason is "timeout", or "grace_timeout" when the guest could not
	// reap the process. Partial output usually shows where it stalled.
	log.Printf("timed out (%s); partial output: %s", result.Reason, result.StdoutString())
}
```

The guest caps the request at its own configured maximum command timeout, and
older guest-agents accept `WithTimeout` but ignore it, leaving the run unbounded.

### Background processes and long-running services

A command returns when its **stdout and stderr reach EOF**, not when the shell
exits. A backgrounded process inherits both streams and holds them open, so this
waits for the server rather than the shell:

```go
// Hangs: the server inherits stdout/stderr.
session.Exec(ctx, "sh", sandbox.WithArgs("-lc", "python3 -m http.server 3000 &"))
```

Redirect **both** streams to detach it:

```go
session.Exec(ctx, "sh",
	sandbox.WithArgs("-lc", "python3 -m http.server 3000 >/home/tenki/http.log 2>&1 &"))
```

Redirecting only stdout is not enough — stderr still holds the stream open — and
`nohup` does not help, because it blocks `SIGHUP` rather than stream inheritance.
This is standard POSIX behavior, the same as Go's own `exec.Cmd` with piped output.

To keep hold of a service instead, use `session.Command(...).Stream(ctx)` and read
from the handle; for services you always want running, start them from a template
start command.

That last option is the durable one. Every exec child runs inside the
guest-agent's own systemd cgroup, so a guest-agent restart kills it, and `nohup`
does not change that. Pause and resume restore VM memory, so a backgrounded
process does survive a pause with the same PID — which makes an ad-hoc service
look more durable than it is. Anything load-bearing belongs in a template start
command with a readiness probe.

## Error handling

SDK maps Connect errors to typed errors. Use `errors.Is`:

```go
if errors.Is(err, sandbox.ErrSessionNotFound) { ... }
if errors.Is(err, sandbox.ErrPermissionDenied) { ... }
if errors.Is(err, sandbox.ErrCommandTimeout) { ... }
if errors.Is(err, sandbox.ErrMissingAuthToken) { ... }
if errors.Is(err, sandbox.ErrInvalidArgument) { ... }
if errors.Is(err, sandbox.ErrUnavailable) { ... }       // transient; *UnavailableError.IsRetryable() is true
if errors.Is(err, sandbox.ErrSessionTerminated) { ... } // also returned when a wait observes a terminal state
```

## Size helpers

```go
sandbox.GB   // 1,000,000,000
sandbox.GiB  // 1,073,741,824
sandbox.MB   // 1,000,000
sandbox.MiB  // 1,048,576
```

## Timeout constants

- `DefaultSessionCreateTimeout` (3m)
- `DefaultSnapshotCreateTimeout` (5m)
- `DefaultRestoreTimeout` (5m)
- `DefaultExecTimeout` (30s) — a suggested value for `WithTimeout`, **not** applied
  automatically; commands are unbounded unless you set a timeout

## Constraints

- File ops are scoped to the sandbox home on server side. Use paths under `/home/tenki/...`.
- Process `cwd` values follow the guest contract: relative paths are normalized under the sandbox guest workdir
  (`/home/tenki` by default), absolute paths are used unchanged, and missing or non-directory targets fail before the
  process starts.
- `cwd` sets the spawned process's directory. A login shell (`bash -lc`) sources the guest's startup files first, so a
  `cd` in `~/.bashrc` or `~/.profile` runs before your command and wins over `cwd`; use `bash -c` when the directory
  must hold.
- Create/list ownership is derived from auth context.
- Volume size: 1 MiB - 100 GiB.
- Session CPU: 1-128 cores. Memory: 256-524288 MiB, aligned to 2 MiB. Workspace limits may be lower.

## Workspace secrets

The workspace client exposes secret management through `client.Secrets` and does not require a sandbox Session:

```go
import "go.luxor.ai/sandbox/workspace"

client, err := workspace.NewWorkspaceClient(workspace.WorkspaceOptions{WorkspaceID: workspaceID})
if err != nil { return err }
defer client.Close()
secret, err := client.Secrets.Create(ctx, "TOKEN", valueBytes, workspace.CreateSecretOptions{Description: "Deploy token", RequestID: requestID})
```

The client uses `LUXOR_AUTH_TOKEN` or `LUXOR_API_KEY` (`TENKI_AUTH_TOKEN` and `TENKI_API_KEY` are still accepted).
Set `BaseURL` or `LUXOR_CLOUD_API_URL` (or `TENKI_CLOUD_API_URL`) to override the cloud API endpoint independently of sandbox
configuration. Set `WorkspaceID` once in the client options. Leave it empty to use the authenticated workspace key's
scope; other callers must specify one.

`Create`, `Update`, `Get`, `List`, `ListVersions`, `Revoke`, and `Delete` return metadata only.
Secret values are `[]byte`; `[]byte{}` creates an empty value. Updates, revocations, and deletions
require `ExpectedRevision`. `Update` changes only what you set, at least one of `Value`,
`ActiveVersion`, `Description`, or `Availability`: a new value or an existing `ActiveVersion` becomes
active and restores a revoked secret, while description and availability changes don't. A pointer
to `""` clears the description. A nil revoke version revokes every version. Revoking the active
version revokes the secret until a new value or an unrevoked version is made active.

`Create(ctx, "TOKEN", valueBytes, workspace.CreateSecretOptions{Repository: "acme/api"})` creates a
secret that only Luxor CI jobs in that repository receive, replacing a workspace secret with the same
name. The repository must be connected to the workspace; `ListRepositories` pages through the
connected repositories and can filter them with `Search`. `Update` moves a secret with
`Availability: workspace.SecretAvailabilityWorkspace`, or with `workspace.SecretAvailabilityRepository` and a
`Repository`; `List` filters by the same `Availability` and `Repository`. `Repository` is empty on
workspace secrets. Managed runtimes and secret policies use workspace secrets only.

Mutations generate a request ID when none is supplied. For retries after an
uncertain result, supply and reuse the same request ID and identical arguments.
The SDK does not retry mutations automatically. `WorkspaceSecretError.Code`
preserves the RPC status, including revision conflicts.

Managed runtimes reference workspace secret names, without accepting their values:

```go
runtime := sandbox.NewTemplateSpec().Start("npm start", sandbox.StartOptions{
    SecretEnv: map[string]string{"API_TOKEN": "app-token"},
})
session, err := client.Create(ctx,
    sandbox.WithImage("team/base:v1"),
    sandbox.WithDirectRuntime(runtime),
    sandbox.WithSecretOverrides(map[string]string{"app-token": "development-token"}),
)
```

`StartArgs` and `ProcessCompose` also support `SecretEnv` in stored templates.
Names resolve in the launching workspace. `WithDirectRuntime` accepts a
runtime-only spec and starts at boot; use Create options for image and resources.
Secret targets cannot also appear in ordinary runtime/session env. Session and
snapshot metadata expose the read-only `HasRuntimeSecrets` marker.

`VariableEnv` maps targets to workspace variables of the launching workspace the
same way, for example `{"API_BASE_URL": "PROD_API_BASE_URL"}`. Variable values are
not secret, so keep sensitive values in `SecretEnv`. A target can come from only
one of the runtime env, the session env, `SecretEnv`, and `VariableEnv`.

## Workspace variables

`client.Variables` manages workspace variables: plain-text configuration for Luxor CI jobs
(`${{ vars.NAME }}`) and sandboxes. It shares the client, authentication, and workspace scope with
`client.Secrets`:

```go
variable, err := client.Variables.Create(ctx, "API_URL", "https://api.acme.dev",
    workspace.CreateVariableOptions{Repository: "acme/web", Description: "Staging API"})
if err != nil { return err }
value := "https://api.acme.com"
_, err = client.Variables.Update(ctx, variable.ID, workspace.UpdateVariableOptions{Value: &value})
```

`Create`, `Update`, `Get`, `List`, and `Delete` return the value, a string of up to 64 KiB that can be
empty or multiline, so keep credentials in secrets. `Update`, `Get`, and `Delete` take the ID that
`Create` and `List` return; a name cannot change. `Update` changes only what you set, at least one of
`Value`, `Description`, `Availability`, or `Repository`; a pointer to `""` empties the value or clears the description.
There are no versions or request IDs: the last write wins, and a deleted variable cannot be restored.
`Repository`, `Availability`, and `ListRepositories` work as they do for secrets.
`WorkspaceVariableError.Code` preserves the RPC status, for example `connect.CodeAlreadyExists` when the
name is taken.

## Runtime secret files

Put `secrets://API_TOKEN` in any text file, regardless of filename or extension. Built templates capture unresolved source text from the guest image; direct launches supply content read on the caller. Values resolve from the launching workspace before managed startup.

```go
// Built template: source is already inside the image.
spec := sandbox.NewTemplateSpec().Start("python3 /app/server.py", sandbox.StartOptions{
    SecretFiles: []*sandbox.RuntimeSecretFile{{
        Path: "/app/.env",
        Format: &sandbox.RuntimeSecretFileSource{Source: "/app/env.tpl-sandbox"},
    }},
})

// Direct launch: read on the caller and upload unresolved text.
content, err := os.ReadFile("env.tpl-sandbox")
if err != nil { return err }
session, err := client.Create(ctx,
    sandbox.WithImage("my-template:latest"),
    sandbox.WithSecretFiles(&sandbox.RuntimeSecretFile{
        Path: "/app/.env",
        Format: &sandbox.RuntimeSecretFileContent{Content: string(content)},
    }),
    sandbox.WithSecretOverrides(map[string]string{"API_TOKEN": "STAGING_API_TOKEN"}),
)
```

Rendering performs one literal pass, without YAML/JSON/dotenv escaping, environment expansion, or recursive substitution. A backslash before a marker escapes it. Authors must ensure the actual consumer accepts the result; do not shell-source rendered secret text. Use a raw reference for exact-byte credentials, including binary values.

Allowed destinations are under `/home/tenki/`, `/home/sandbox/`, `/workspace/`, or `/app/`. Files are private, owned by tenki, and replaced atomically. Duplicate destinations, unsafe paths, and missing references fail startup. Limits: 64 KiB per secret, 256 KiB per source/output file, 1 MiB total source/output, 32 files, and 64 references across environment and files.

Guest values remain frozen across retries, restart, and ordinary resume; replacement Sessions adopt updates. Escape a file marker as `\secrets://NAME` to preserve `secrets://NAME` for separately authorized outbound injection; the marker grants no authority by itself. See [the file delivery contract](../../../docs/sandbox-secret-files.md) for lifecycle and path details.

## Transparent HTTPS secrets

Create `API_TOKEN` through the workspace Secrets client, then save and select a request policy:

```go
_, err := workspaceClient.Secrets.Policies().Create(ctx, "example", []*workspace.SecretRequestRule{{
    Origin: "https://api.example.com", Methods: []string{"POST"},
    PathPrefix: "/v1/", Header: "Authorization", Secrets: []string{"API_TOKEN"},
}}, "")
if err != nil { return err }
session, err := client.Create(ctx, sandbox.WithSecretPolicies("example"))
```

Use `StartOptions.SecretPolicies` or `ProcessComposeOptions.SecretPolicies` for template requirements.

Send `Authorization: Bearer secrets://API_TOKEN` from the sandbox. The reference uses the actual secret name. No alias or injection override is required. Rules can instead select a `queryParameter` or `jsonPointer`, with one location per rule and one or more names in `secrets`.

Policies belong to a workspace and apply only to sessions that select them. Template-required names resolve in the launching workspace; explicit selections add to them. Policy edits and deletion affect subsequent requests on attached sessions. Rotation uses the active value, and revoked or deleted secrets are denied. Deleting and recreating a name does not retarget existing bindings.

Every referenced location must match a selected policy before the request is forwarded. Existing egress rules still apply. An unavailable resolver fails closed. Ordinary values and absent fields remain unchanged.

HTTPS interception requires a capable node and guest trust in the managed CA. Permit only trusted origins and paths: an upstream that echoes credentials can expose a value to the guest. See the [workspace secrets guide](../../../docs/src/product/workspace-secrets.md) for location limits and lifecycle behavior.

## Session injection credentials

This feature is gated per workspace (`sandbox-session-credentials`); it defaults to off.
Use credential create explicitly, even with an empty list, to bind session ownership atomically.
Ordinary create and the existing GitHub token option keep their current behavior. There is no
fallback to guest environment variables or to ordinary create if the RPC is unavailable.

Rules specify an origin, methods, path prefix, and destination header. Values are bytes;
returned metadata contains only credential ID, name, revision, and revoked status. Keep the
returned revision for conditional updates: omitted means unconditional, zero means create-only,
and a positive revision means compare-and-set. Revoke accepts the same revision presence.

The guest sends `secrets://NAME` in the configured header. For git, store the **base64-encoded
bytes of `user:token`** and configure the guest header as `Authorization: Basic secrets://GIT`.
The proxy replaces the marker with the pre-encoded value; it does not decode Basic credentials.
The examples below assume `gitCredentialBytes` (Python: `git_credential_bytes`) already contains
that base64 text, obtained outside the guest.

```go
input := sandbox.InjectionCredentialInput{
    Name: "GIT", Value: gitCredentialBytes,
    Rules: []sandbox.InjectionRule{{
        Origin: "https://github.com", Methods: []string{"GET", "POST"},
        PathPrefix: "/your-org/your-repo.git", Header: "Authorization",
    }},
}
session, credentials, err := client.CreateWithInjectionCredentials(ctx, []sandbox.InjectionCredentialInput{input}, sandbox.WithName("review"))
if err != nil {
    // Handle WaitReadyFailedError or TemplateRuntimeFailedError to recover the admitted session.
    return err
}
revision := credentials[0].Revision
updated, err := session.SetInjectionCredential(ctx, input, &revision)
if err != nil { return err }
_, err = session.RevokeInjectionCredential(ctx, "GIT", &updated.Revision)
```

Pass `nil`, `&zero` (where `zero` is a `uint32`), or a positive `*uint32` for the three revision states.
Create uses the normal options, readiness wait, and partial-admission errors; those errors retain
the admitted session for cleanup. Credential metadata is also returned when a later readiness wait fails.
Template runtime failure details do not include credential metadata, so none is returned for those failures.

## GitHub token injection (opt-in)

```go
session, err := client.Create(ctx, sandbox.WithGitHubToken(token), sandbox.WithGitHubTokenInjection(true))
// Later, on a session created with injection:
err = session.RotateGitHubToken(ctx, replacementToken)
```

The option defaults to false: absent or false preserves the existing raw `GH_TOKEN` and
`GIT_TOKEN` environment behavior. Opting in requires the workspace feature
`sandbox-session-credentials` and nodes supporting HTTPS interception. All of the
session's HTTPS traffic is intercepted, including traffic to unrelated hosts; clients
must trust the guest CA and be compatible with the interceptor. Unsupported servers,
disabled features, or unavailable capable nodes fail creation without falling back to
raw tokens. RPC error status is preserved through the SDK's existing redacted errors.

The guest sees `GH_TOKEN=secrets://SDK_GITHUB_API` and the same `GIT_TOKEN` value.
The SDK stores a raw API credential named `SDK_GITHUB_API` and a pre-encoded Git
credential named `SDK_GITHUB_GIT`. Neither actual value is placed in the guest environment.
`gh` uses the API placeholder; SDK Git helpers and direct `git clone`, `git fetch`,
and `git push` inherit `GIT_CONFIG_*` session environment settings for
`Authorization: Basic secrets://SDK_GITHUB_GIT`, HTTP/1.1, an empty credential helper,
and disabled redirects, scoped to `https://github.com/`. Do not override those settings
or use `gh auth setup-git` / `gh auth login` to replace this configuration. Processes
that discard the session environment must supply the same Git settings themselves.

Only github.com is supported; a non-default `GH_HOST` is rejected. No token is granted
to Enterprise, redirects, LFS storage hosts, or other hosts. Repositories are selected
by Git helpers after creation, so credential rules are host-scoped: API methods
GET/POST/PUT/PATCH/DELETE/HEAD/OPTIONS at `https://api.github.com/`, and GET/POST at
`https://github.com/`. The current injection selector only supports path prefixes, so
it cannot restrict an unknown repository to the `info/refs`, `git-upload-pack`, and
`git-receive-pack` suffixes. The Git rule covers those endpoints but also other paths
on that host. Use explicit injection credentials with repository path prefixes if
narrower scope is required.

A nonempty token is required. Caller-supplied `GIT_CONFIG*` environment entries are
rejected to prevent ambiguous authentication. Create-time `cloneRepoUrl` (Go
`WithCloneRepo`, Python `clone_repo_url`) is rejected with this option because older
node-side cloning embeds the token in a URL; call the SDK Git clone helper after
creation instead. The option does not rewrite credentials independently supplied in
other environment variables, URLs, setup scripts, or template secrets.

Rotation is for sessions created with this opt-in. It updates API then Git credentials
using two audited RPCs and does not change the guest environment. The updates are not
atomic: on failure, the first may already have succeeded. Retry the method with the
same replacement token to update both; no automatic retry or environment fallback occurs.
Keep the `SDK_GITHUB_API` and `SDK_GITHUB_GIT` names reserved when combining this option
with explicit injection credentials.

## Managed tailnet DNS

Set `TailnetAttachment.AcceptDNS` to a pointer to `true` to resolve short MagicDNS names through the attachment.
This requires a guest with the unchanged Luxor systemd-resolved configuration.
Omitting the option preserves existing DNS behavior; explicit `false` disables managed short-name search.
Managed DNS must be enabled for your workspace.

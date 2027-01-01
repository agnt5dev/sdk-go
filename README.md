<p align="center">
  <a href="https://agnt5.com"><img src="https://agnt5.com/images/github/github-repo-sdk-banner.png" alt="AGNT5: the reliable platform for AI agents and workflows" width="100%"></a>
</p>

# AGNT5 Go SDK

[![Go Reference](https://pkg.go.dev/badge/github.com/agnt5dev/sdk-go/agnt5.svg)](https://pkg.go.dev/github.com/agnt5dev/sdk-go/agnt5)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

Build reliable AI agents and durable workflows in Go. AGNT5 checkpoints each
workflow step, so a run that fails partway resumes from its last completed step
instead of starting over. The SDK provides typed workers and runtime clients,
push and pull workers, streaming, batches, tool calling, agents with
multi-agent handoffs, human-in-the-loop (HITL) waits, progressively disclosed
skills, MCP, evals, sandbox interfaces, and structured runtime events.

[Documentation](https://agnt5.com/docs) · [Starter templates](https://github.com/agnt5dev/templates) · [Website](https://agnt5.com)

## Requirements

- Go 1.26.5 or newer
- An AGNT5 runtime for deployed execution

## Installation

The module path is `github.com/agnt5dev/sdk-go`:

```bash
go get github.com/agnt5dev/sdk-go@latest
```


## Quick start

Register typed functions and workflows with a worker:

```go
package main

import (
	"context"
	"log"

	"github.com/agnt5dev/sdk-go/agnt5"
)

type GreetInput struct {
	Name string `json:"name"`
}

type GreetOutput struct {
	Message string `json:"message"`
}

func main() {
	worker := agnt5.NewWorker("hello-go")

	err := agnt5.RegisterFunction(
		worker,
		"greet",
		func(ctx *agnt5.Context, input GreetInput) (GreetOutput, error) {
			ctx.Logger().Info("greeting user", "name", input.Name)
			return GreetOutput{Message: "Hello, " + input.Name + "!"}, nil
		},
	)
	if err != nil {
		log.Fatal(err)
	}

	if err := worker.Run(context.Background()); err != nil {
		log.Fatal(err)
	}
}
```

See [`examples/quickstart`](examples/quickstart) for a runnable function and a
workflow with a durable step.

## Event triggers

Use `WithTriggers(EventTrigger(...))` or `WithTriggers(WebhookTrigger(...))`
when registering a workflow. Filtering, input mapping, batching, and delays
are not supported yet. Leave `FilterExpression`, `InputMapping`,
`BatchWindowMS`, and `DelayExpression` unset; registration rejects nonempty
expressions and nonzero batch windows with an error naming the option.

## Scoped memory

Inside a handler, use `ctx.Memory().KV(scope)` to select run, user, session, or
global memory. User and session scopes use the invocation's `user_id` and
`session_id` metadata, respectively. Supply those IDs when invoking the component
with `WithRunUserID` and `WithRunSessionID`. Runs with the same scope ID use the
same namespace in the configured `StateStore`.

Starting with v0.10.6, operations return `ErrMemoryUserIDRequired` or
`ErrMemorySessionIDRequired` from `Get`, `Set`, `Delete`, and `List` when the
matching ID is missing, before accessing storage. Check these errors with
`errors.Is`. `Working()` and `Conversation()` also require a session ID because
they use session-scoped memory. The accessor signatures are unchanged.

In v0.10.5 and earlier, missing user and session IDs silently fall back to the
run ID. Supply the matching ID to share memory across runs, or explicitly choose
`MemoryScopeRun` for per-run data.

## Worker logs and traces

Workers export application and lifecycle logs, invocation spans, and nested
step/model spans through OTLP gRPC, but only when `OTEL_EXPORTER_OTLP_ENDPOINT`
names a collector. With it unset, nothing leaves the worker, and the worker
writes one warning to stderr at startup saying so. Workers that AGNT5 runs and
`agnt5 dev` set it for you.

Only the generic `OTEL_EXPORTER_OTLP_ENDPOINT` turns export on. Once it is set,
`OTEL_EXPORTER_OTLP_LOGS_ENDPOINT` and `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` can
send logs and traces to separate destinations, but on their own they don't turn
export on.

An `https://` endpoint is reached over TLS, verified against the operating
system's root certificates; an `http://` endpoint is plaintext, for a collector
on the same host or network. Set `OTEL_SDK_DISABLED=true` to turn export off even
when an endpoint is set, or `OTEL_TRACES_EXPORTER=none` to turn off traces only.
Export is best effort; worker shutdown drains both queues within a shared
five-second limit.

`ctx.Logger()` keeps writing durable journal events and also exports application
logs. To forward standard `log/slog` records, wrap your handler before starting
workers:

```go
logger := slog.New(agnt5.NewSlogHandler(slog.NewJSONHandler(os.Stderr, nil)))
slog.SetDefault(logger) // optional: use logger directly for a private logger

// Inside a component; derived contexts retain run and trace attribution.
slog.InfoContext(ctx, "processing order", "order_id", orderID)
```

The bridge preserves the supplied handler's output, groups, and level filter.
Pass the invocation context to `InfoContext`, `ErrorContext`, and similar calls.
Calls without that context stay with the local handler. The SDK does not replace
process-global loggers or trace providers.

Records carry `log_source=application`, `agnt5.run.id`, `run_id`, and active
`trace_id`/`span_id` fields. The worker resource supplies project, deployment,
worker, and application identity; a worker that bootstraps from a service key
takes these, and its workspace, from the control plane. Spans also carry canonical workspace, project,
and deployment identity for trace access checks. W3C `traceparent` metadata is continued; pull
jobs with only a runtime trace ID retain that ID without fabricating a parent.
Spans include component names and attempt/error information; they do not add
handler input/output or model prompts to telemetry.

## Invoke a deployed component

```go
client, err := agnt5.NewClient(
	"https://gw.agnt5.com",
	agnt5.WithAPIKey("agnt5_sk_..."),
	agnt5.WithClientDeploymentID("deployment-id"),
)
if err != nil {
	log.Fatal(err)
}

response, err := client.Run(
	context.Background(),
	"greet",
	GreetInput{Name: "Ada"},
)
if err != nil {
	log.Fatal(err)
}

var output GreetOutput
if err := response.DecodeOutput(&output); err != nil {
	log.Fatal(err)
}
```

The client also supports submission and polling, SSE streams, batches,
cancellation, workflow resume, chat, and evaluation.

## Connect a user's accounts (preview)

Your backend can ask for a link where one of your users connects their own
account at a provider, and list what they connected. Both calls need an API key
with the `accounts` scope.

```go
sam := client.Principal("u_sam")

link, err := sam.ConnectLink(ctx, "github",
	agnt5.WithConnectLinkReturnTo("https://app.example.com/settings"))
if errors.Is(err, agnt5.ErrConnectLink) {
	// The *agnt5.CredentialBrokerError says why in its ConnectLink field.
}
// Send Sam to link.URL. It is a secret for Sam alone, so don't log it.

accounts, err := sam.Accounts().List(ctx)
```

## Evaluate components

Single and concurrent batch evaluation use the same scorer specs as the Python
and TypeScript SDKs:

```go
result, err := client.Eval(context.Background(), agnt5.EvalRequest{
	Component: "greet",
	Input: map[string]any{"name": "Ada"},
	Expected: "Hello, Ada!",
	Scorers: agnt5.NormalizeEvalScorers(
		"exact_match",
		agnt5.Correctness{},
	),
})
if err != nil {
	log.Fatal(err)
}

score, ok := result.GetScore("exact_match")
```

The SDK includes all AGNT5 deterministic and judge built-ins, versioned judge
presets, trace assertions, tool-trajectory helpers, typed scorer errors, and
`Client.BatchEval`. Pull workers advertise locally executable built-ins, and
all workers intercept built-in scorer dispatch before custom component lookup.

Custom scorer names cannot shadow AGNT5 built-ins:

```go
err := agnt5.RegisterScorer(worker, agnt5.ScorerConfig{
	Name: "quality_check",
	Scope: agnt5.ScorerScopeItem,
	Handler: func(ctx context.Context, request agnt5.ScorerRequest) (agnt5.ScorerResult, error) {
		return agnt5.PassingScorerResult("quality checks passed"), nil
	},
})
```

A scorer can check how the agent worked with `request.ToolCalls()`,
`request.ToolCallNames()` and `request.TotalTokens()`. A deployed scorer receives
`TraceEvalContext`, not `Trace`, so its tool calls have a name, status and timing
but no arguments.

## Agents and chat

`NewAgent` requires an explicit `LanguageModel`; the Go SDK does not silently
select or emulate a provider. Agents default to 10 model turns, and
`WithAgentMaxTurns` can lower or raise that limit. Ordinary tool failures are
recorded in `ToolCallDetails` and returned to the model as tool messages so it
can recover. HITL pause errors still stop the loop for runtime resumption.

The tool calls of one model reply run together. When a tool depends on an earlier
call of the same reply, such as "click" then "type", create the agent with
`WithAgentMaxParallelTools(1)`: its calls then run one at a time, in order.

To call a tool from a handler yourself, use `CallTool`. The call is recorded like
one the model makes, so a resumed run gets the saved result instead of running
the tool again:

```go
receipt, err := agnt5.CallTool[Receipt](ctx, postSlack, map[string]any{"text": "Hi"})
```

`RegisterChatBot` advertises the bot as an `agent` component because that is the
runtime chat routing contract. `Client.Chat` sends the gateway's `message`
request shape and decodes the returned run envelope. Chat metadata values must
be strings, matching the gateway contract.

Live MCP clients perform the initialize handshake lazily, correlate concurrent
JSON-RPC responses through a single reader, discard late canceled responses,
and propagate connection shutdown to pending calls. HTTP/SSE connections retain
the negotiated `MCP-Session-Id`.

An MCP stdio server is often a third-party program, so it does not inherit the
worker's environment, which holds AGNT5 and model provider keys. It gets only
`HOME`, `LOGNAME`, `PATH`, `SHELL`, `TERM` and `USER` (on Windows, `APPDATA`,
`HOMEDRIVE`, `HOMEPATH`, `LOCALAPPDATA`, `PATH`, `PROCESSOR_ARCHITECTURE`,
`PROGRAMFILES`, `SYSTEMDRIVE`, `SYSTEMROOT`, `TEMP`, `USERNAME` and
`USERPROFILE`), plus the variables in the server's `ServerConfig.Env`, whose
values win. This is the list the official MCP SDKs pass on. Everything else no
longer reaches the server, including proxy and certificate settings
(`HTTP_PROXY`, `HTTPS_PROXY`, `NO_PROXY`, `SSL_CERT_FILE`,
`NODE_EXTRA_CA_CERTS`), `TMPDIR`, `LANG`, `LC_*`, and keys a server used to
pick up implicitly, such as `GITHUB_TOKEN`. Pass what a server needs in `Env`:

```go
transport, err := agnt5.NewStdioMCPTransportConfig(ctx, agnt5.ServerConfig{
	Transport: agnt5.TransportTypeStdio,
	Command:   "npx",
	Args:      []string{"-y", "@modelcontextprotocol/server-github"},
	Env:       map[string]string{"GITHUB_TOKEN": os.Getenv("GITHUB_TOKEN")},
})
```

If a server exits before it answers, its last 20 stderr lines are written to
stderr as a `[WARN] agnt5` line, which is usually where a missing variable shows
up.

Printing a model config, `ServerConfig`, `HTTPSandbox`, `SSEMCPTransport` or
`Client` with `fmt` shows API keys, header values and `Env` values as
`<redacted>`; the fields themselves are unchanged. `json.Marshal` and `slog`'s
JSON handler still write them in full, so don't log these configs as JSON.

Agents can load selected `SKILL.md` capabilities on demand and materialize their
bundled resources into a sandbox without placing full skill bodies in the
initial prompt:

```go
sandbox := agnt5.NewInMemorySandbox()
agent, err := agnt5.NewAgent(
	"researcher",
	agnt5.WithAgentModel(model),
	agnt5.WithAgentInstructions("Use the matching skill before acting."),
	agnt5.WithAgentSandbox(sandbox),
	agnt5.WithAgentSkillsFromDir("./skills", "pdf-extraction"),
)
```

`SkillFromPath`, `DiscoverSkills`, `ResolveSkills`, and `WithAgentSkills` support
pre-resolved or programmatic skill catalogs. `DiscoverAgentsMD`, `LoadAgentsMD`,
and `WithAgentGuidance` add outermost-first project guidance before the skill
catalog. A configured sandbox automatically adds the standard execute, write,
read, and list tools; its file interface also supports recursive deletion.

## Worker configuration

| Variable | Purpose |
| --- | --- |
| `AGNT5_COORDINATOR_ENDPOINT` | Worker coordinator endpoint |
| `AGNT5_ENGINE_URL` | Direct engine endpoint for checkpoints and events |
| `AGNT5_PROJECT_ID` | Project identity used by workers |
| `AGNT5_DEPLOYMENT_ID` | Deployment routing identity |
| `AGNT5_WORKER_MODE` | `push` or `pull` dispatch mode |
| `AGNT5_MAX_CONCURRENCY` | Maximum concurrent work |
| `AGNT5_API_KEY` | Service key used by the client |
| `AGNT5_GATEWAY_URL` | Gateway base URL used by the client |

### Customer-hosted workers

For a worker on a customer Docker host or Kubernetes cluster, set
`AGNT5_API_KEY_FILE` instead of coordinator, engine, project, and deployment coordinates. The SDK
recognizes the file-backed bootstrap automatically; there is no separate external-worker mode.
`AGNT5_ENVIRONMENT` is an optional
placement selector, and `AGNT5_CONTROL_PLANE_URL` defaults to
`https://api.agnt5.com`.

`Worker.Run` discovers its authorized placement, exchanges the service key for
a short-lived workload bearer, switches to pull mode, and refreshes credentials
on reconnect. The service key is never sent to the runtime. External endpoints
require verified TLS except for the explicit loopback development path.

See the package configuration types for retry, slot, lease, queue, and
streaming controls.

## Examples

- [`examples/quickstart`](examples/quickstart) — functions and workflows
- [`examples/pull-worker`](examples/pull-worker) — pull-mode worker
- [`examples/streaming`](examples/streaming) — streaming output
- [`examples/serverless-http`](examples/serverless-http) — serverless HTTP

The shared Rust foundation and cross-SDK conformance contracts live in
[`agnt5dev/sdk-core`](https://github.com/agnt5dev/sdk-core).

## Response wait

Run and stream calls wait up to **5 minutes** by default. Set the per-call wait
to any value from zero to 24 hours. Zero returns a pending receipt immediately
after acceptance. This controls response waiting, not the workflow execution
deadline: accepted work continues when the wait expires or the client disconnects.

```go
options := []agnt5.RunOption{
    agnt5.WithRunComponentType(agnt5.ComponentTypeWorkflow),
    agnt5.WithWaitTimeout(time.Minute),
}
result, err := client.Run(ctx, "process_order", order, options...)
err = client.StreamEvents(ctx, "process_order", order, handleEvent, options...)
```

`WithWaitTimeout` accepts durations in whole milliseconds. `Run` returns `202`
pending receipts directly, without additional polling. `StreamEvents` delivers
`stream.wait_expired` when the wait expires, or `stream.detached` for a `202`
receipt. Use the run ID to read status/results. Chunk-only `Stream` returns
`RunError` with the run ID when waiting ends.

The default HTTP timeout allows at least the wait plus 10 seconds, or the client
timeout if longer. Use `WithRunTimeout(75*time.Second)` to set it explicitly;
the context deadline may end the request earlier.

`BatchStream` and the `/batch/stream` endpoint have been removed. Use `Batch`
and `GetBatchStatus` to submit and observe batch work.

## Structured assertions

`structured_assertions` is a reserved built-in scorer. The pure-Go implementation
conforms to the [SDK-core contract](https://github.com/agnt5dev/sdk-core/tree/82e98e984749f80a31ff6302ba508d55974c608d/crates/eval-scorers)
and runs through `ScorerRegistry.Run` without user registration. It can also run locally:

```go
result := agnt5.StructuredAssertions(agnt5.ScorerRequest{
    Output: []int{1, 2, 3},
    Expected: map[string]any{"expected_length": 3},
    Config: map[string]any{"assertions": []any{
        map[string]any{"name": "unique_ids", "expr": "unique(output_json)"},
        map[string]any{"name": "count", "expr": "size(output_json) == expected.expected_length"},
    }},
})
```

The score is the fraction of assertions that pass; `score_threshold` defaults to
1. Configuration and input errors always fail. Assertions use a bounded JSON
expression language; they never execute Go code.

## Serverless signing

Set `SigningSecret` in `serverless.Options` to a resolver that returns the
provider-side HMAC secret. Invokes with no resolved secret return HTTP 503
(`WORKERLESS_SIGNING_SECRET_REQUIRED`) before running user code. Missing or
invalid signatures with a configured secret return 401. The manifest remains
available for discovery.

For local development only, `serverless.Options{AllowUnsigned: true}` permits
unsigned invokes when no secret resolves and logs a warning at startup. It
still verifies requests when a secret is configured. An omitted resolver warns
at startup; a resolver that returns empty warns on its first failed invoke.
AGNT5 activation and dispatch still require a signing secret, regardless of
this SDK option.

## Development

For local pull-worker benchmarks, set `AGNT5_CORE_METRICS_LOGS=1` to emit
`AGNT5_CORE_METRIC` JSON observations on stderr. These correlate slot occupancy
through completion acknowledgment, actual step body time, and activation RPC
time including retries. They include run and worker identifiers, never input
or output payloads. Observation logging is disabled by default.

```bash
gofmt -w .
go vet ./...
go test ./...
```

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Report security issues according to
[SECURITY.md](SECURITY.md).

## License

Licensed under the [Apache License 2.0](LICENSE).

## Declared durable steps

Use `NewStep` to declare a typed, workflow-local operation. Call `Execute` from
an existing workflow context with an explicit stable key. The step is not
registered as a standalone component.

```go
prepareSearch, err := agnt5.NewStep("prepare-search",
    func(ctx *agnt5.Context, topic string) (map[string]string, error) {
        return map[string]string{"query": topic}, nil
    },
    agnt5.StepConfig{MaxAttempts: 3, Timeout: 5 * time.Second},
)
if err != nil {
    return err
}
// Inside a registered workflow handler:
result, err := prepareSearch.Execute(ctx, "durable agents", "search-query")
```

The handler starts after activation admission is acknowledged, and its result
returns after completion is acknowledged. These two calls record the durable
lifecycle without additional function checkpoints. Retries reuse the activation
identity with runtime-owned attempts; each receives a fresh JSON copy of the
input. Completed steps replay their committed result. Inputs and outputs must
be JSON serializable; use exported struct fields with JSON tags.

`StepConfig` supports `MaxAttempts`, `InitialInterval`, `MaxInterval`, `Backoff`
(`constant`, `linear`, or `exponential`), `Multiplier`, and `Timeout`. Retries
are immediate when `InitialInterval` is zero. Handler timeouts are cooperative:
pass the handler context to I/O and honor cancellation. External effects still
need idempotency; `ctx.Activation()` exposes the activation's idempotency key.

Declared steps fail explicitly without runtime activation support.

`Step` and `StepWithKey` work with and without it. They are the one way to run
work as a step inside a workflow, including a function handler:

```go
receipt, err := agnt5.Step(ctx, "charge_payment", func(ctx *agnt5.Context) (Receipt, error) {
    return ChargePayment(ctx, order)
})
```

When the step name is a function registered with `WithRetry`, the step retries
its closure with that policy; otherwise the closure runs once. A retried
attempt runs the whole closure again, so do not change captured values before
returning an error. Steps inside it that finished return their results, and the
one that failed runs again. The same holds inside a declared step. It is only
for steps that the closure calls itself: steps that it calls from goroutines run
again in every attempt, whether they finished or failed. So does a step of the
closure itself, if a goroutine calls one of the same name. To keep the result of
one, give it a key (`StepWithKey`). To try it again too, use `NewStep` with
`MaxAttempts`.

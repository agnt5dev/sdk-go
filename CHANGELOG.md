# Changelog

All notable changes to the AGNT5 Go SDK are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project follows [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- A pull worker can commit `run.started` as soon as it receives a run, and run your code only after the runtime has it. It does so for every attempt, resumed workflows included, with one extra durable append per attempt. The start is sent again until the runtime answers. Meanwhile the worker keeps renewing the lease, for up to a minute, and then lets it run out. The worker drops the job without running your code, with one warning that says why, if the lease has moved or ended, if the run was cancelled or already has its outcome, or if the worker isn't permitted to write to it. A start that the runtime refuses for good, for example because the run's input is too large, fails the run with the error code `RUN_START_REFUSED` and the reason, and it isn't tried again. When the worker stops, it drops a job whose start can't be on the journal yet. If the start may be there, the worker waits for the answer and runs the job if the start was saved, for up to 25 seconds after the stop, so the run doesn't lose an attempt in which your code never ran. A job that is already running is cancelled at once, as before. It happens only when the runtime offers `run_started_on_receipt_v1`, which says it takes one `run.started` for each lease, including the lease a paused run is resumed under, and ignores a repeat. With any other runtime nothing changes. `AGNT5_RUN_STARTED_ON_RECEIPT=disabled` turns it off. Push and serverless workers are unchanged.

### Fixed

- A run no longer fails when its partition has no leader for a while after a step ran. The worker stopped after 20 tries, about 19 seconds, and a new leader takes about 20. It now sends the step's record again until the runtime answers, at most 2.25 seconds apart, and stops at once when it loses the run, the run is cancelled or the worker shuts down.
  - After 300 seconds the attempt ends without reporting a failure. The attempt still counts: its lease runs out, and the run goes on if it has an attempt left and fails if it was the last. A step that wasn't recorded may run again.
  - From then on the run's `Context` is done, and every step, tool call and pause returns an error that matches `ErrStaleActivationAuthority` or a context error, without running its function. What the handler returns is dropped. Your deferred functions still run. Go can't stop a handler that ignores both the error and its context, so check `ctx.Err()` before you do something outside a step.
  - Events that go ahead of a step follow the same rule and share the 300 seconds. If the connection breaks after the runtime recorded them but before it answered, they are recorded twice.
  - This applies only to runs whose steps are recorded with one write, on a runtime that offers `activation_writes_v1`.
- A run no longer fails when the coordinator is away for a few seconds while the worker records the start or the result of a step. The worker stopped after 6 tries, about 1.5 seconds. It now tries again for 45 seconds, and stops at once when it loses the run, the run is cancelled or the worker shuts down. Sending one of these calls again is safe: the runtime answers a repeat with what it recorded first.
  - It also tries again when the runtime can't tell whether the call was recorded, as just after a partition's leader changed. That failed the run at once.
  - It also tries again when the runtime answers `segment sealed`, which it does while a partition changes leader. That failed the run at once too. Other `FAILED_PRECONDITION` answers still do.
  - It also tries again when the runtime can't take a model call's result yet because the run's lease renewal is still being copied to its replicas (`storage error: lease authority has an uncommitted journal transition`), as just after a leader change. Other internal errors still fail the run at once.
  - When the runtime renews no leases either, the call ends with the run's lease, and no failure is reported. The lease is 60 seconds by default, so that can be before the 45 seconds are over.
  - This covers steps, tool calls, model calls, child agents and pauses. Before, a worker that couldn't record a pause within 3 tries also dropped its other running jobs.
  - Events that go ahead of a step are sent again only when it is certain that none arrived, because the runtime would record a second copy. If the connection breaks while they are sent, the step fails as before. Events that weren't sent are kept instead of lost.
  - Steps of a runtime without durable steps are still sent once.
- A finished run keeps its result when the runtime is away as the worker reports it. The worker stopped after 3 tries, which took less than a second when nothing answered. It then dropped the result, so the run was worked through again, and it also dropped its other running jobs. It now sends the result again for up to 300 seconds, at most 2 seconds apart, for as long as it holds the run's lease. Sending a result again is safe: the runtime keeps one for each lease.
  - A result waits no longer than the run's lease, which is 60 seconds by default. The worker goes on renewing the lease, so a result waits the full 300 seconds only if the runtime still answers the renewals.
  - A waiting result keeps its slot, and the worker's other slots go on. A worker whose slots all wait takes no new runs. Shutting the worker down doesn't wait for results, as before.
  - When the runtime refuses a result, or doesn't take it or a pause in time, only that run is affected. The worker logs a warning and keeps its other jobs. The run's lease runs out, and the run goes again if it has an attempt left.
  - Events that don't fit into the result go ahead of it and wait in the same way. If the connection breaks after the runtime recorded them but before it answered, they are recorded twice.
- A worker that loses a run's lease while the handler runs no longer records the handler's error as a failure of the run.
- A worker sends a step's record again when the leader of the run's partition refused it because too few replicas were reachable.

## [0.14.2] - 2027-01-01

### Upgrade notes

- **Finish waiting runs first if you run your own workers without `AGNT5_ACTIVATION_ARTIFACT_SHA256`.** A run that began on an earlier version and holds an answer to a question stops with `ErrNondeterministicReplay` when a worker on this version continues it, also when it has only one question. Those workers could save an answer under the number of an earlier question, and nothing in the run tells the two cases apart. Before you upgrade, let runs that wait for a person finish on the earlier version, or start them again afterwards. Don't set `AGNT5_ACTIVATION_ARTIFACT_SHA256` for the first time in the same upgrade while such runs wait: the worker then can't tell that the run began without it, and an answer can go to the wrong question. Workers that AGNT5 deploys, and those that `agnt5` starts for you, have the variable set and aren't affected by this.
- **On the same workers, let runs with steps inside other steps finish too.** Without the variable, earlier versions numbered all of a run's steps of one name together, so a worker on this version can't always tell which step a saved result is of. A run that is under way during the upgrade then stops with `ErrNondeterministicReplay` instead of running a finished step again or taking another step's result. That can happen when the run used one name both inside a step and elsewhere, when it called a failed step again and that step has steps inside it, and when it ran steps at the same time. It can also happen when a step failed, the workflow went on, and the step ran again and finished later, still before the upgrade. Let such runs finish on the earlier version before you upgrade, or start them again afterwards. A run goes on when its steps ran one after another and none is inside another, or each has a name of its own. A step with a `StepWithKey` key always keeps its result.
- **On the same workers, a finished pause can wait again.** Without the variable, earlier versions kept a run's pauses in the worker's memory. After the upgrade, a run that began before it waits again for the pauses it reaches again, for their full time.
- **With the variable set, runs keep their answers, with two exceptions.** A run stops with the same error when it holds an answer whose question isn't certain and a finished step ran more than once, because that step may have asked. And a workflow that asks a question at the same time as a step that asks one, with both answered on an earlier version, can still give one of them the other's answer. Finish such runs on the earlier version too.
- **Let runs finish that asked more than once in steps inside one with retries.** Earlier versions gave the steps inside a new number on each try. When such a run gets the answer to its second or a later question, a worker on this version can't tell whether that was another question or the first one in another try. So the run stops with `ErrNondeterministicReplay` when it asked in a step inside one with retries, the outer step isn't on its first attempt, and another inner step that may have asked has finished. An example is a step with retries that calls `Step(ctx, "confirm", ...)`, got a yes there, failed, and waits in the `confirm` of its next try. A pause can count as an attempt, so a step that asked in two inner steps and never failed can stop too. The same goes for a run that got more than one answer in such a step itself: on the earlier version, a resumed step read the first one again. It also goes for a step with retries that asked one question itself and then one in a step inside it, even if nothing failed. A run with one answer goes on. Finish these runs on the earlier version before you upgrade, or start them again afterwards. Don't let workers on both versions continue the same runs: the earlier version runs the finished inner steps again when it retries.
- **A run that an earlier version paused can still act on an old answer once after a failed try.** Earlier versions don't save which answers a failed try used. When a step with retries got a yes, failed, and the run paused before the step asked something else, that question can get the old yes after the upgrade, as it did before. The same goes for a run that waited with a yes and fails after the upgrade before it gets to the question. And they don't save how many model calls the failed tries made. So a run that they paused in a later try, after a model call or an agent of the step itself, still goes on from the first try's result once, and a no to what the later try asked can be lost. Finish such runs on the earlier version, or start them again after the upgrade.

### Added

- `client.Principal(userID)` (preview) names one of your own users. `ConnectLink(ctx, "github", WithConnectLinkReturnTo(...))` makes a one-time link where that person connects their account at a provider, and `Accounts().List(ctx)` lists the accounts they connected, with each one's state and scopes and never a token. Both need an API key with the new `accounts` scope. The link's `URL` is a secret for that person, so `fmt` and `slog` print it as `<redacted>`; `json.Marshal` doesn't. An empty user ID returns `ErrUserIDRequired`.
- `client.Principal(userID).Accounts().Revoke(ctx, connectedAccountID)` (preview) disconnects one of a person's accounts. AGNT5 stops using it within 30 seconds, deletes its copy of the token and asks the provider to revoke it. A key the person pasted keeps working at its provider until they delete it there. Revoking twice changes nothing, and an id the person has no account with matches `ErrConnectedAccountNotFound`.
- `Accounts().List` (preview) says why an account can't be used: `Reason`, such as `ReasonAccessRemoved` or `ReasonPermissionMissing`, `ReasonSince` and `MissingScopes`. An account that lacks a scope one agent needs stays active, because it still works for the others.
- `CredentialBrokerError`, with a `Code` and `Retryable`, for a refused call: `Code` is `"scope_required"` for a key without the `accounts` scope. One that matches `ErrConnectLink` has why a link can't be made in `ConnectLink`: `ConnectLinkProviderNotSupported`, `ConnectLinkNoOAuthApp` or `ConnectLinkReturnToNotAllowed`.
- `(*Context).Now` returns the run's current time and records it, so a replay reads the same time.
- A run started with `Client` from inside a run names that run as its parent: `Run`, `Submit`, `Stream`, `StreamEvents`, `Batch` and `Chat`, when they get the handler's context or one made from it. The Runs page shows it under the run that started it, and a runtime that keeps a dev session's saved data apart gives it the same data. A per-user agent that calls and waits for its own instance is refused at once instead of waiting forever. An `X-Parent-Run-ID` set with `WithRunHeader` still wins, and so does a `parent_run_id` in a batch's or an item's metadata.
- Telemetry that a worker sends to AGNT5 carries the worker's runtime token, so AGNT5 can tell who sent it. The token goes only to the host of the worker's runtime endpoint, and only over TLS; a collector of your own never gets it. An `authorization` value in `OTEL_EXPORTER_OTLP_HEADERS` is kept.
- Workers name their run when they read state, and when they write session, user and global state. A runtime that keeps a dev session's saved state apart from production's needs this. Workers announce it as `saved_data_environment_v1`.
- `WithAgentMaxParallelTools` limits how many tool calls of one model reply an agent runs at once, and `Agent.MaxParallelTools` holds the limit. With 1, calls run one at a time in the order of the reply, for tools that depend on an earlier call, such as "click" then "type". The default is no limit. An agent called by another has a limit of its own. Changing the limit doesn't affect how a run that is under way resumes.
- `CallTool` calls a tool from a handler and records it, as an agent does for the tools that its model calls: `receipt, err := agnt5.CallTool[Receipt](ctx, postSlack, input)`. The run shows the call, and a resumed run gets its result without running the tool again. `ToolRegistry.CallTool` still records nothing.
- Steps, and the tools that an agent's model or `CallTool` calls, can be made to fail or time out from `agnt5 faults` in a dev session, without changing your code.

### Changed

- An agent runs the tool calls of one model reply together instead of one after another. Three lookups that take 2 s each take about 2 s, not 6. The model still gets the results in the order it made the calls, and a resumed run replays the finished calls and runs only the others.
  - These keep their place in the reply, with nothing running beside them: a tool that has `WithoutDurableToolActivation`, as `AskUserTool` and `RequestApprovalTool` do; a handoff; the sandbox tools that run code or write files; and `load_skill`, when the skill can have files to put in the sandbox.
  - Two calls to agents that work in the same sandbox run one after the other, and so do a call to an agent that works in its caller's sandbox and the calls beside it. Handlers of one run can now be called from several goroutines at once.
  - In a hosted run whose runtime doesn't record each tool call, calls still run one at a time. They also do when a worker without `AGNT5_ACTIVATION_ARTIFACT_SHA256` continues a run that may have begun on an earlier version.
  - When one call fails, the others finish. An error that stops the run is raised once they have.
  - A tool that relies on an earlier call of the same reply being done, such as "click" then "type" on one page, may now start before it. Give that agent `WithAgentMaxParallelTools(1)`, or do both in one tool call.
- **Breaking for misconfigured workers:** a worker that can't use the runtime's durable steps now refuses to run steps and pauses. `Step`, `StepWithKey`, `Sleep`, `Now` and a declared step's `Execute` return an error that matches `ErrDurabilityUnavailable` and says what to change. Before, the worker logged a warning and kept pauses in memory, so a restart started them again. It happens with `AGNT5_DURABLE_ACTIVATION_MODE=disabled`, with an `AGNT5_ACTIVATION_ARTIFACT_SHA256` that isn't a SHA-256 or doesn't match the deployment, and on a worker with no deployment ID. Functions that use none of these keep working, and so do workers on a runtime that offers no durable steps.

### Fixed

- Claude keeps its reasoning between the steps of an agent's tool loop. Its thinking now goes back with the result of the call it led to. Before, it was dropped, so Claude started each step without the reasoning behind its last call. The earlier reasoning counts as input tokens. A run started on an older version resumes as it would have there. `AgentResult.Messages` and trace events leave the reasoning out, so a new run that starts from those messages begins without it.
- `ReasoningEffort` reaches the Claude models that take it. It was dropped before. `none` and `minimal` are sent as `low`, Claude's lowest level.
- A step with retries no longer acts on an old answer. When a step asked "Charge?", got a yes and failed, the next try asked again. If the answer was now no, the resumed step started from the top, read the yes and charged. A later try now uses the answer it has when the question has the same text, type and options, and nobody is asked twice. When it asks something else, that is a new question with an answer of its own, also after the run was resumed. This goes for questions that the step asks itself, and for those in an inner step that hasn't finished. An inner step that finished keeps its result, so its question isn't asked again, also when what it asks about has changed: a yes to "Charge 10?" then stands for a charge of 500. If the input of such a step can change, ask it in a `StepWithKey` with the input in the key. Outside steps with retries nothing changes: a question is known by its place, so its text can hold a time. In the first try after the run was resumed, that goes for steps with retries too. A question whose text isn't known gets the answer to the latest question asked in that place, so don't let the text depend on `ctx.Attempt()`. The next entry has the exception.
- An old yes no longer answers a new question when the run pauses between a try that failed and that question. A step with retries asked "Charge 10?", got a yes and failed. The next try called `ctx.Sleep`, or asked something in an inner step, and then asked "Charge 1000?". The resumed run took the yes for it and charged 1000. The same happened when a try failed before it got to the question that had the yes. When a try fails, the answers given in that step and in the steps inside it are now only for a question with the same text, type and options, and a pause saves which those are. So a text with a time in it is asked again after a failed try of its step, and not after one of another step. One case is left: when the worker is lost after the try failed and before the run pauses, nothing says that the try failed, and the next question in the same place can still get the old answer.
- A run that is resumed in a later try of a step goes on from the model calls and agents of that try. When a step with retries calls a model or runs an agent itself, each try calls it again. The resumed run read the first try's results: it asked "Charge 10?" again, took the yes to it and charged, and the no to "Charge 1000?" was lost. A pause now also saves how many calls the failed tries made, by step and by name, and the resumed run counts on from there. So the result that the question was about comes back, no call is made twice, and a call that failed in an earlier try doesn't come back either. Three limits are as before. A model called with the workflow's context, not the one that the step's function gets, can still lose a later no. And calls that a step makes at the same time are told apart by the order in which they start, which can differ after a pause: a resumed run can then swap their results, or stop with `ErrNondeterministicReplay` when their prompts differ. Give each such call a `StepWithKey` step of its own. And when a try that was resumed fails between two model calls that it had already made, the next try's first call can take the number of the second one, and the run stops with `ErrNondeterministicReplay` when their prompts differ.
- A run that paused for a time after a question goes on from what that pause saved. After a pause, the runtime also still sends what the last question saved, and the worker took that older state for the newer one. So it forgot the pauses that had finished since the question: a workflow that ran a step, asked a question and then called `ctx.Sleep` twice stopped with "sleep activation is already executing". It also went back to older counts of model calls and of failed tries. This needs no change in the runtime.
- An agent whose tool gets `ErrNondeterministicReplay` stops with it. It gave the error to its model, which could go on without the person.
- When a step with retries is tried again, the steps and pauses inside it that finished aren't done again. This holds for `NewStep` with `MaxAttempts` and for `Step` with the name of a function registered with `WithRetry`. Each try gave the steps inside new numbers, so an inner step that had reserved stock did so again on each try, a finished pause waited again, and a question asked in an inner step was asked again. After a worker was lost, the same steps kept their results. Now both cases go the same way. The inner step that failed runs again, and the steps inside that one keep their results too. If the outer step went on from a failed inner step to another one, that failure is kept, as running the step again could take the other branch. All of this is for steps that the outer step's function calls itself. Four things are as before. An inner step with a `StepWithKey` key is one step in the whole run, so its failure is final. Inner steps that the function calls from goroutines run again on each try, whether they finished or failed, as nothing says which branch a result is of. The same goes for a step that the function calls itself, if a goroutine calls one of the same name. That includes a step whose failure the function went on from, so a fallback and the step itself can both happen. A question in such a step is asked again, and a resumed run can read the first answer to it. When a goroutine calls a step whose name another step in the function has too, and they have no keys, one of the two can get the other's result after a failed try and a pause or a lost worker, as before. Give these steps a key, and `MaxAttempts` with `NewStep` if they should be tried again. Model calls and child agents that the outer step makes itself also run again. And after a worker is lost, the recorded failure of an inner step comes back once more before that step runs again, which uses up a try at each level of steps, so give a step with such steps inside a few more attempts than you expect it to need.
- A pause keeps its deadline when a customer-hosted worker restarts. A Go worker with no `AGNT5_ACTIVATION_ARTIFACT_SHA256` didn't use durable steps, so its pauses started again. It now works the value out from its deployment ID, as the Python and TypeScript SDKs do. A run that began before the upgrade keeps the results of the steps it finished, also of those inside a step that hadn't finished. When it went on from a failed step to another call of that name, it gets the failure again, with its text only, so `errors.Is` and `errors.As` can't match it. When a saved result may be of another step, because the earlier versions numbered the steps inside others together with the rest, the run stops with `ErrNondeterministicReplay`: see the upgrade notes. It also stops when the runtime no longer knows the order in which two or more steps were saved.
- A `ctx.Sleep` inside `Step` or `StepWithKey` pauses the run, as it does inside a step made with `NewStep`. On a worker that uses durable steps, it was recorded as the step's failure and ended the run. When the run resumes, the step's function starts again from the top, so put work that comes before the pause in a step of its own. A worker that kept pauses in memory until now, because it had no `AGNT5_ACTIVATION_ARTIFACT_SHA256`, ran that work once.
- A workflow no longer skips a pause after a step with a pause inside it. Unnamed pauses were numbered across the whole run, and a finished step isn't run again when the run resumes, so the workflow's later pauses got the numbers of finished ones. An unnamed pause inside a step is now numbered within that step. A run that began on an earlier version keeps the pauses it finished, if its worker used durable steps then. A worker without `AGNT5_ACTIVATION_ARTIFACT_SHA256` didn't, so its finished pauses can wait again. When a run's record shows one number used by two pauses, one of which may have waited twice, the run stops with `ErrNondeterministicReplay`: start it again, or finish it on the earlier version.
- A question asked with `AskUser` or `RequestApproval` after a step that asked one no longer gets that step's answer. Questions were numbered across the whole run, and a finished step isn't run again when the run resumes, so the workflow's later questions moved up and took answers given to earlier ones, without anyone being asked. A question inside a step is now numbered within that step. Some runs that wait for an answer during the upgrade stop: see the upgrade notes.
- `WaitForResult` keeps waiting when the server answers 503, as it does while it restarts, until its own timeout. One 503 used to end the wait. If the server still answers 503 at the timeout, the timeout's message says so.
- `GetResult` returns the status "unknown" for every 503. It returned a completed run, with `IsSuccess` true, when the 503's body was JSON without fields such as `error` or `status`, as a proxy can send. A 503 that isn't JSON returned a `*ClientError`, and now returns "unknown" too. "Unknown" doesn't mean the run failed: call again, or use `WaitForResult`.
- `Run` and `GetResult` return a `*ClientError` for an error answer that isn't about a run. An answer of 400 or above whose JSON has none of a run's fields, such as `{"message":"try later"}` from a proxy, was returned as a completed run with `IsSuccess` true. A failed run, and a refusal with an `error` field, are returned as before.
- Two serverless steps with the same name both run. The second call of `serverless.Step`, and a second `ctx.Sleep` with the same name or with no name and the same duration, got the first one's result, so the second step or pause was skipped. Each call is now its own. A step called inside another step's function is counted apart from the workflow's own, so a resumed run can't mix up their results. That needs the call to come from the goroutine the outer step's function runs in: a step called from a goroutine that function starts still needs a name used nowhere else in the workflow. A run that began on an earlier version keeps the old answers for the names it had already saved, and logs a warning when a later call gets one. When a workflow goes on from a failed step to another call of that name, a resumed run gets the failure again. It has the same message, and `errors.Is` and `errors.As` match it as before for sentinels, for typed errors, for timeouts and for the standard file errors. Two checks can't be restored: `errors.Is` where the error decides in an `Is` method of its own, which logs a warning with the step's name, and `errors.As` into an interface of your own. After a resume, a workflow with such a check can take its "don't retry" branch, and that branch can run a step that didn't run before. Of a typed error's fields, only its own exported ones that hold text, a number or a boolean come back, such as a status code. Text is cut at 1 KB. Every other field is empty, and so is one whose name suggests a secret, such as `APIKey` or `AccessToken`, so credentials in an error don't get into the run's record. In the message, which is cut at 4 KB, and in text fields, the user info in a URL, the value of a query parameter or an HTTP header whose name suggests a secret, and the token after `Bearer` or `Basic` are replaced with `REDACTED`. That catches common forms, not every secret, so keep credentials out of error texts. `errors.Is` can't match an error whose text held one, and a warning names the step. `errors.Is` knows a sentinel by its type and text, so give each sentinel you check a text of its own: two with the same text both match after a resume. When an error's `Error` method can't do without an empty field, such as a client error's `Request` and `Response`, that field holds an empty value instead of nil, so the method doesn't panic.
- The documentation of `WithSleepKey` says that a key names one pause. On a worker, a second `ctx.Sleep` with the same key doesn't wait again, so give each pause in a loop its own key. The behavior is unchanged.
- A step that failed for good returns its recorded error when the run reads it again, on a retry of the run or in a replay. The `*ActivationError` now ends with the step's own message, and `errors.Unwrap` gives that error alone. Before, it said only that the outcome was unknown. It still matches `ErrActivationUnknownOutcome`.
- On a worker, code that checks a failed step's error takes the same way when the run is replayed. `errors.Is` and `errors.As` match the recorded error as they matched the first one, for sentinels, typed errors, timeouts and the standard file errors, so a retry loop goes on. Before, the replayed error had a text and no type, so such a loop stopped, and the run could end with that error or take its "don't retry" branch. The limits are the same as for serverless steps, above: checks that an error decides in an `Is` or `As` method of its own, and `errors.As` into an interface of your own, can't be restored, only simple fields come back, and each sentinel needs a text of its own. A step recorded by an earlier version has only its text.
- State writes that one run makes at the same time, from tool calls or goroutines, no longer refuse each other. Of four or more, some could fail with a version conflict. Messages added with `Memory().Conversation().Append` at the same time are all kept.
- Session, user and global state writes no longer fail on a runtime that checks worker sign-in. They are refused there unless they name the run they belong to.
- A pull worker's running jobs carry on when its session expires, which happens once an hour. The worker registers a new session on the same connection, and lease renewals, completions and run-scoped state writes use it. Before, the worker cancelled every running job and reconnected, and each of those runs waited for its lease to expire before it ran again.
- A job whose completion the runtime refuses with a permission error no longer cancels the worker's other jobs.
- `agent_judge` tells the model which fields to return and that the score runs from 0 to 1. It did neither, so a model could score on a larger scale, and a failing verdict was then capped to 1 and passed.
- `agent_judge` reports an error when the model's score is outside 0 to 1, instead of capping it. If your own prompt, criteria or `output_schema` asks for a larger scale, such as 1 to 5, change it to 0 to 1 or use `choice_scores`. Other judges still cap the score.
- `agent_judge` uses `choice_scores`, `output_schema` and `use_cot`, as in the Python and TypeScript SDKs. It ignored them before.
- A step no longer fails when a runtime node hangs while recording it. The coordinator answers such a call with `CANCELLED` once its own timeout passes. The SDK took that for a cancellation and failed the step with `ErrActivationCancelled`. It now sends the same request again, for a step write and for `BeginActivation`, `CompleteActivation` and `FailActivation`, as the Python and TypeScript SDKs do, without running the step's function again. A cancellation of the caller's own context still ends the step at once. If the runtime never answers, the error is now `ErrActivationUnknownOutcome`, because the record may have been written.

## [0.14.1] - 2026-12-23

### Added

- Workflow steps take one runtime call instead of two when the runtime offers `activation_writes_v1` and assigns a run with nothing recorded: the worker runs the step, then records its start and outcome with one `WriteActivations` call. Writes from concurrent runs share calls of at most 256 writes and 1 MiB, and each run is in one call at a time, so a slow partition holds up only its own runs. A step that hands off to another agent records its start before the child run begins. The SDK goes back to `BeginActivation` and `CompleteActivation` on its own, with one warning, when the runtime doesn't serve the call or the run already has recorded steps, and uses step writes again when a new worker session offers them. Set `AGNT5_ACTIVATION_WRITES=classic` to always use the two calls.

## [0.14.0] - 2026-12-22

Includes the changes prepared as 0.13.2, which was not released.

### Added

- `AskUserTool()` and `RequestApprovalTool()` give an agent a tool that pauses the run for a person, as in the Python and TypeScript SDKs. The model gets the user's text, or `"approve"` or `"reject"`, as the tool's result. Run the agent from a workflow handler, between steps.
- `ScorerRequest` has `ToolCalls()`, `ToolCallNames()` and `TotalTokens()`, so a deployed scorer can check how the agent worked, as in the Python and TypeScript SDKs. They read `Trace` when it has what they need, and otherwise `TraceEvalContext`, which is what the platform sends a deployed scorer. Calls read from there have a name, status and timing, but no arguments, which the platform leaves out.
- `(*Agent).AsTool()` lets an agent consult another agent and carry on, as in the Python and TypeScript SDKs: `WithAgentTools(specialist.AsTool())`. The tool is named `ask_<agent>`, as in Python, and takes a required `message`. The specialist is recorded as a child agent in the caller's run, so a resumed run replays its response instead of running it again. Its description is the specialist's instructions; `WithToolDescription` sets another.
- Report the local source fingerprint at run start when provided by `agnt5 dev`.

### Changed

- A run that already recorded model calls, steps or child agents inside another step, tool or child agent on an earlier version may fail to resume on this one, as it could before. Let such runs finish before you upgrade a worker.
- A run whose agent can't confirm that a tool call was recorded now fails at that point. It could finish before, if it never had to resume.

### Fixed

- A workflow that pauses after one of its agent's tools returned a struct or an integer above 2^53 can resume. The resumed run gave the model the tool's result in a different form, with struct fields reordered or the integer rounded, so the next model call no longer matched the recorded one and the run failed with `NON_DETERMINISTIC_REPLAY`. The model now gets the recorded JSON both times. Runs that paused on an earlier version can resume too, unless the tool returned a type whose JSON is a string but isn't `string` itself, such as `time.Time`: the model now gets that text without quotes.
- A workflow that pauses after one of its agent's tools failed can resume. The resumed run gave the model "unknown outcome" in place of the tool's own error, with the same result. The tool's error is now replayed, as in the Python SDK. An agent's failed tool call is therefore final, also with `RecoveryPolicyIdempotentRetry` or `RecoveryPolicyDurableSteps`: a resumed run no longer runs it again, because the model has already acted on the error.
- A tool that calls `ctx.AskUser` or `ctx.RequestApproval` on a deployed worker no longer hands the model an internal error and lets the run finish without asking. A tool call is durable by default and cannot pause, so the run now fails with a `ToolCannotPauseError` (match it with `errors.Is(err, agnt5.ErrToolCannotPause)`) that says how to fix it: add `WithoutDurableToolActivation()` to the tool, or use one of the new tools. An agent reached by a handoff cannot pause either and fails the same way.
- An agent on a Gemini model that leaves out tool-call IDs runs every tool call. The SDK named the first call of each response `call_0`, so when the model called the same tool again in a run, the tool didn't run: the model got the earlier result, or a `NON_DETERMINISTIC_REPLAY` error if the arguments differed. Each response now gets its own IDs, as in the Python SDK.
- An agent stops with the error when the runtime can't confirm that a tool call was recorded, as it already did for a model call. This includes an agent used as a tool. It used to give the model that error as the tool's result and carry on. A resumed run then found the recorded result instead, and failed with `NON_DETERMINISTIC_REPLAY`.
- An agent tool that pauses the run is no longer recorded as a failed tool call.
- An `llm_judge` whose prompt template uses `{{context}}` gets the run's trace: which steps ran, in what order, and their errors. It got `null` unless the judge was configured with a context, so a judge made in Studio couldn't see what the agent did. A configured context is still used first. The trace has no tool arguments or results, and is cut at `max_evidence_chars` (20,000 characters by default). `{{context.field}}` picks one value from the full trace, with the same limit.
- A resumed run no longer fails with `NON_DETERMINISTIC_REPLAY`, or calls a model again, because a finished step, tool or child agent made model calls or ran steps of its own. Model calls, steps and child agents were numbered across the whole run, and a replayed parent skips the ones inside it, so later ones got another number. They are now numbered within their parent, as in the Python SDK.
- `TraceScorer` fails an empty or nil trace with "No trace provided for glassbox scoring". Limits such as `MaxTokens`, `MaxLMCalls`, `DurationUnder` and `NoErrors` hold when there are no events, so a scorer that received none passed whatever the agent did. A scorer that passed only for that reason now fails.

## [0.13.1] - 2026-12-12

### Fixed

- A workflow whose earlier steps returned more than about 175 KB in total can pause and resume. On a runtime that offers `resume_state_by_reference_v1`, `AskUser` and a durable `Sleep` no longer send the results of steps and timers the runtime has already recorded; a resumed run replays them from the runtime without running them again. A runtime without the capability gets the same pause as before, and still fails a pause past that size. Answers to earlier pauses still travel with the pause.
- A workflow that asks with `AskUser`, sleeps with a durable `Sleep`, then asks again no longer asks the first question a second time. The runtime doesn't send an earlier answer when the timer fires, so the sleep now carries the answers given before it, and the resumed run returns each `AskUser` the answer it was given.

### Security

- Send the Google Gemini API key in the `x-goog-api-key` header instead of the request URL, for `Generate`, `CreateCachedContent` and `DeleteCachedContent`, and drop it when a redirect leaves the scheme, host and port of the request. Go removes `Authorization` on a redirect to another host, but not this header. Connection and timeout errors used to print the URL, key included, into error messages, run events, spans and logs. Transport errors from every model provider, MCP SSE servers, `HTTPSandbox` and `Client`, and `ClientError` messages, now also redact credential query parameters (`key`, `api_key`, `apikey`, `api-key`, `access_token`) as `REDACTED`. The errors keep their type, so `errors.As` with `*url.Error` still works.
- Export telemetry only when `OTEL_EXPORTER_OTLP_ENDPOINT` is set. Workers without it used to send logs and traces in plaintext to `grpc.agnt5.com:3418`; now they keep them in the process and write one warning to stderr at startup saying export is off. The per-signal `OTEL_EXPORTER_OTLP_LOGS_ENDPOINT` and `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` variables don't turn export on; once the generic endpoint is set they still pick separate destinations. `OTEL_SDK_DISABLED=true` turns export off. An `https://` endpoint uses TLS, verified against the system roots, and an `http://` endpoint stays plaintext. Workers that AGNT5 runs and `agnt5 dev` set the endpoint and are unchanged. This reverses the 0.12.1 default that sent traces to `grpc.agnt5.com:3418`.
- **Breaking:** MCP stdio servers no longer inherit the worker's environment. They get only `HOME`, `LOGNAME`, `PATH`, `SHELL`, `TERM` and `USER` (the Windows equivalents on Windows) plus the variables in their `ServerConfig.Env`, whose values win, matched case-insensitively on Windows. Proxy and certificate settings (`HTTP_PROXY`, `HTTPS_PROXY`, `NO_PROXY`, `SSL_CERT_FILE`, `NODE_EXTRA_CA_CERTS`), `TMPDIR`, `LANG`, `LC_*` and keys a server picked up implicitly, such as `GITHUB_TOKEN`, no longer reach it. Pass what a server needs in `Env`, for example `Env: map[string]string{"GITHUB_TOKEN": os.Getenv("GITHUB_TOKEN")}`. To pass the whole worker environment on purpose, as before, copy it into the map:

  ```go
  env := map[string]string{}
  for _, entry := range os.Environ() {
  	if name, value, ok := strings.Cut(entry, "="); ok {
  		env[name] = value
  	}
  }
  env["GITHUB_TOKEN"] = token
  config.Env = env
  ```

  A server that exits before answering has its last 20 stderr lines written to stderr as a `[WARN] agnt5` line, which is usually where a missing variable shows up. Its stderr used to be discarded.
- `fmt` output (`%v`, `%+v`, `%#v`, `%s`, `String`, `GoString`) of `OpenAIConfig`, `AnthropicConfig`, `GoogleConfig`, `AzureOpenAIConfig`, the model types built from them, `ServerConfig`, `HTTPSandbox`, `SSEMCPTransport` and `Client` shows API keys, header values and `Env` values as `<redacted>`; an empty key still prints as empty. Worker bootstrap credentials, workload tokens and the worker's private key are redacted the same way. The fields keep their types and values. Three things to know:
  - A struct of yours that embeds one of these types, such as `type MyConfig struct{ agnt5.OpenAIConfig; Extra string }`, picks up the promoted `Format`, `String` and `GoString`, so `%+v` of it prints only the embedded config and not `Extra`. Give your type its own `Format` or `String`, or hold the config in a named field instead of embedding it.
  - A pointer to one of these types prints without the leading `&`: `%+v` of `&cfg` shows `{...}`, not `&{...}`.
  - Only `fmt` is covered. `json.Marshal`, and so `slog`'s JSON handler, still write `APIKey` and header values in full, so don't log these configs as JSON.

## [0.13.0] - 2026-12-05

### Added

- File parts in model messages, in the AI SDK's shape. `Message.Parts` holds `TextPart` and `FilePart` values (or pointers to them), in order; set `Content` for text only, or `Parts` for mixed content. `Parts` is a named `[]Part`, so a `[]Part{...}` literal assigns to it. A `FilePart` carries `Data` or an http(s) `URL`, a `MediaType` and an optional `Filename`. OpenAI, Anthropic and Google send images and PDFs, and audio where the model takes it (Gemini, and OpenAI's `-audio` models, wav and mp3 only). Parts marshal to `{"type":"text","text":...}` and `{"type":"file","data":...,"mediaType":...}`, and `Parts` decodes from that JSON, with `data` read as base64, a base64 data URL or an http(s) URL. An unknown part type fails to decode.
  - URL file data is refused with `*UnsupportedFunctionalityError` for now; downloads come in a later release.
  - Files are refused on Azure OpenAI and on the OpenAI-compatible providers other than OpenAI itself.
  - A message whose parts hold only text is sent as plain text, on every provider and in every role, so text parts in tool results and tool-call turns reach the model.
- `Message.Text()` returns a message's text whether it was set in `Content` or in text parts.
- Errors returned before any provider request, and before a durable model call is recorded, so a file is never dropped silently. None is retryable, and a durable model call or a retried step that fails with one is not retried:
  - `ErrInvalidContent` when a message sets both `Content` and `Parts`.
  - `*InvalidDataContentError` (`Code` is `CodeInvalidDataContent`) for a missing or malformed media type, data that doesn't decode, an empty file, both `Data` and `URL`, a URL that isn't http(s), a data URL whose media type differs from the part's, or a part that is neither a `TextPart` nor a `FilePart`. Marshalling a `FilePart` with both `Data` and `URL`, or a non-http(s) URL, fails with it too.
  - `*UnsupportedFunctionalityError` (`CodeUnsupportedFunctionality`) for a file the provider, model or message role can't take, with `Functionality`, `Provider` and, when the model is the reason, `Model`. `Provider` is a short id shared by every AGNT5 SDK: `openai`, `anthropic`, `google`, `azure-openai`, an OpenAI-compatible provider's id such as `groq`, or `openai-compatible`.
  - `*FileTooLargeError` (`CodeFileTooLarge`) above `MaxFileBytes` (20 MiB) per file or `MaxRequestMediaBytes` (50 MiB) per call, with `Limit` set to `FileLimitPerFile` or `FileLimitPerCall`.
- Media types are normalized before they are sent: lower case, no parameters, and `image/jpg`, `audio/mp3` and `audio/x-wav` mapped to the names providers accept. Model ids are matched without regard to case. A model or media type the rules don't list goes to the provider, which decides.
- Trace events and durable model records describe a file by its media type, size and filename, never its bytes. A durable model call's key covers a file by its SHA-256 and size, in the form every AGNT5 SDK uses; a request without parts keys exactly as before.

### Changed

- A step with a retry policy, and a durable model call under `RecoveryPolicyIdempotentRetry` or `RecoveryPolicyDurableSteps`, no longer retries an error that has a `Retryable() bool` method returning false. Such an error fails the same way on every attempt, so retrying it only spent attempts.

### Fixed

- Pull workers report their CPU and memory use to the runtime. Capacity reports left both at 0, so the runtime's check that stops adding slots to a worker at its CPU or memory target never fired, and a worker close to its memory limit kept taking more runs, any one of which could get the worker, and every run on it, killed. Each report now carries the container's memory working set (usage less reclaimable page cache) over its memory limit and its CPU time since the last report over its CPU quota, both read from the container's cgroup (v2, then v1). Without a cgroup or a limit, as on macOS or in an unlimited container, they stay 0, which the runtime treats as unknown.

## [0.12.1] - 2026-11-20

### Fixed

- Self-hosted workers now export trace spans. With no OTLP endpoint set, traces go to `http://grpc.agnt5.com:3418`, the endpoint logs already used and the one the Python and TypeScript SDKs export to; before, traces were skipped, so a run on a self-hosted worker completed with no spans. Set `OTEL_TRACES_EXPORTER=none` to turn traces off. Explicit `OTEL_EXPORTER_OTLP_ENDPOINT` and `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` values are unchanged.
- Spans and logs from a worker that bootstraps from a service key carry the project, deployment and worker IDs from worker discovery, and the workspace ID from the runtime token. Before, telemetry started before discovery, so these attributes were empty and the platform could not attribute the spans to the run. `AGNT5_WORKSPACE_ID` and `WithWorkspaceID` still take precedence.

## [0.12.0] - 2026-11-20

### Security

- Workers running on AGNT5-hosted infrastructure attach a runtime workload token to every worker gRPC call, unary and streaming. When `AGNT5_WORKLOAD_BROKER_URL` and `AGNT5_WORKLOAD_TOKEN_FILE` are both set and the self-hosted API key exchange is not configured, the worker sends the pod's identity token from `AGNT5_WORKLOAD_TOKEN_FILE` to the broker's `/internal/workload/token` endpoint for an `agnt5-runtime` token and sends it as `authorization: Bearer`. The token is refreshed a minute before it expires, re-reading the identity file each time so a rotated identity is picked up. If the broker is unreachable at startup the worker logs a warning, runs without a token and keeps retrying in the background. Token values are never logged. Self-hosted workers are unchanged.

### Removed

- **Breaking:** remove `Task` and `TaskWithKey`. `Step` and `StepWithKey` are now the one way to run work as a step inside a workflow. Call the handler from the step's closure: `agnt5.Task(ctx, "charge", in, Charge)` becomes `agnt5.Step(ctx, "charge", func(ctx *agnt5.Context) (Receipt, error) { return Charge(ctx, in) })`. The step no longer records its input or emits `function.started` and `function.completed` events under the step, so traces show the step alone.

### Changed

- **Breaking:** the closure passed to `Step` now receives `*agnt5.Context` instead of `context.Context`, matching `StepWithKey`. Change the parameter type; `*agnt5.Context` is still a `context.Context`. Use the closure's context for nested work so it is recorded under the step. `serverless.Step` is unchanged.

### Fixed

- Pull workers dial a runtime URL without a port on the scheme's standard port: `https://grpc.agnt5.com` dials port 443 and `http://` URLs dial port 80. Before, the worker failed with "missing port in address" when discovery returned such a URL. Explicit ports, IPv6 literals and TLS verification are unchanged.
- Pull workers accept the `self_hosted` placement from worker discovery, which replaces `customer_docker`. `customer_docker` and `customer_kubernetes` are still accepted.
- `ctx.AskUser` and the serverless `WaitForUser` decode typed text inside a multiselect answer: an entry `"__custom__:<text>"` in the JSON array becomes its text, so ticked options and typed text arrive together (`["ai","__custom__:Rust"]` returns `["ai","Rust"]`). Only multiselect questions are decoded this way, as in the Python and TypeScript SDKs: a JSON array answering a text, select or approval question, or a question of unknown type, is returned exactly as sent, and so is a multiselect answer without such an entry. Both packages share one decoder.
- `Step` and `StepWithKey` now apply the retry policy of the registered function they are named after (`WithRetry`, `WithBackoff`). Before, the policy only took effect when the function was run on its own, so inside a workflow the first error failed the step. A step whose name is not a function registered with a retry policy still runs once.

## [0.11.0] - 2026-11-04

### Added

- Add typed workflow-local `NewStep` declarations and `DeclaredStep.Execute` with explicit stable keys. Declared steps use acknowledged activation admission and completion without extra function checkpoints, preserve committed replay, and support runtime-owned retry attempts, input snapshots, and cooperative handler timeouts. Existing function, `Step`, and `Task` behavior is unchanged.

## [0.10.9] - 2026-11-02

### Fixed

- Let in-flight steps finish before a workflow suspends. A workflow that started
  steps concurrently and then reached a durable `ctx.Sleep` suspended straight
  away, which released the run lease those steps were running under, so they
  failed with `CONTENDED`. The timer now runs inside the worker while other
  steps are in flight, and only the time left once they finish goes back to the
  runtime. `ctx.AskUser` waits for them the same way before it pauses, so a step
  that never finishes holds the pause back.
- Treat a timer that the runtime replays as finished, instead of failing the
  run. A timer that completed inside the worker before a restart replays this
  way.
- Report worker and service version 0.10.9 in registration and telemetry.

## [0.10.8] - 2026-11-02

### Changed

- Pull workers now ask for a 60-second lease by default instead of 300 seconds,
  matching the Python and TypeScript SDKs. A crashed worker's runs recover about
  a minute after the crash rather than five. Set `AGNT5_CLAIM_TIMEOUT_MS` to
  keep a longer lease.
- Report worker and service version 0.10.8 in registration and telemetry.

## [0.10.7] - 2026-10-07

### Fixed

- Reject unsupported trigger filters, input mappings, batching and delays during
  component registration instead of allowing the runtime to skip them.
- Report worker and service version 0.10.7 in registration and telemetry.

### Changed

- `Client.ResumeWorkflow` now accepts a string answer, matching the gateway
  contract. Convert values held as `any` to a string before calling it. Pass a
  JSON-array string for multiple selections.

## [0.10.6] - 2026-10-06

### Security

- **Breaking:** serverless invokes now require a non-empty signing secret. A
  missing secret returns HTTP 503 (`WORKERLESS_SIGNING_SECRET_REQUIRED`) before
  executing user code. For local development, explicitly set `AllowUnsigned: true`;
  this logs a startup warning and permits unsigned invokes only when no secret
  resolves. Configured secrets are still verified. The manifest remains public.

### Fixed

- User- and session-scoped memory operations return `ErrMemoryUserIDRequired` or
  `ErrMemorySessionIDRequired` when the matching ID is missing, before accessing
  storage. This also applies to working and conversation memory. Previously,
  these scopes silently used the run ID, so another run could not read the data.
  Supply the matching ID or choose run-scoped memory explicitly for per-run data.
- Classification judges now require an allowed label in their prompts and recover
  a missing label from a usable Pass/Fail verdict or a unique nearest choice score.
  Invalid, ambiguous, or malformed responses return a scorer error instead of
  counting as a completed failed score. Valid explicit labels remain authoritative.
- Update the default worker/service version to 0.10.6; v0.10.5 still reported
  0.10.4 in worker registration and telemetry.

## [0.10.5] - 2026-10-02

### Fixed

- OpenAI reasoning models (the gpt-5 and gpt-6 families and the o-series) are sent `max_completion_tokens` instead of `max_tokens` and no `temperature`, which those models reject with a 400; gpt-4o and gpt-4.1 keep the classic parameters.
- An OpenAI-compatible call with tools on gpt-6 sends `reasoning_effort: "none"` when no effort is set: Chat Completions only accepts tools on gpt-6 with reasoning off, so Go agents with tools failed on `gpt-6-luna`.
- Provider errors keep the provider's response body (truncated to 2 KB), so a 400 says what was rejected instead of only "HTTP 400". A non-JSON error body is reported the same way instead of as a decode error.
- Claude Opus 4.7 and later, Sonnet 5, Opus 5 and Fable no longer receive `temperature`, which they reject with a 400. The Anthropic default `max_tokens` rises from 1024 to 16384 for them (4096 for older Claude), since thinking counts toward it.
- The built-in LLM judges accept `provider/model` ids (the prefix picks the provider and is not sent to it), and a failed judge model call returns an error instead of a score of 0.

### Added

- `GenerateRequest.ReasoningEffort` and `WithAgentReasoningEffort`: `"none"`, `"minimal"`, `"low"`, `"medium"` or `"high"`, sent as `reasoning_effort`.
- `AzureOpenAIConfig.Model` (and `OpenAIConfig.UnderlyingModel`) name the model behind a deployment or alias, so a deployment called `production` that serves gpt-6 gets reasoning-model parameters. Defaults to the deployment name.

## [0.10.4] - 2026-10-01

### Fixed

- Serverless responses now send `"events": []` instead of `"events": null` when a
  workflow completes, suspends or fails without emitting an event, and user-input
  suspensions without options send `"options": []`. Runtimes that predate the
  null-tolerant workerless parser rejected these responses (AGNT5-1417).

## [0.10.3] - 2026-09-25

### Added

- Built-in structured assertions with SDK-core conformance, bounded execution, and named result metadata.

### Fixed

- Durable model, tool and delegated-agent activations begun inside an agent
  iteration now carry that iteration as a reader-only display parent, so Studio
  nests them under the iteration instead of beside the owning workflow step
  (AGNT5-1243). Ownership, activation identity, digests and replay are
  unchanged. `internal/pb` is regenerated from sdk-core 0.3.1 for the
  `display_parent_correlation_id` field; runtimes that predate it ignore it.

## [0.10.2] - 2026-09-22

### Fixed

- One slow model provider response no longer fails the whole run. OpenAI, Anthropic and Google model calls default to a ten-minute request timeout, bounded by the run's own deadline, instead of a fixed 60 seconds, and retry up to twice with jittered exponential backoff when the provider times out or answers 408, 429, 500, 502, 503, 504 or 529, honouring `Retry-After`. This matches the Python and TypeScript SDKs, including the `AGNT5_LM_MAX_RETRIES`, `AGNT5_LM_INITIAL_DELAY_MS` and `AGNT5_LM_MAX_DELAY_MS` overrides. A request that still fails returns a `ModelRequestError` that says whether the provider timed out (AGNT5-1251).
- The worker reports its service version as 0.10.2; 0.10.1 still reported 0.10.0.

## [0.10.1] - 2026-09-22

### Added

- Opt-in external-worker mTLS with persistent authentication selection, certificate-bound tokens and restart-safe certificate renewal after a lost response.
- Independent server certificate trust through system roots or `AGNT5_WORKER_SERVER_CA_FILE`.

### Upgrade

- Existing bearer workers retain their default behavior. Enable `AGNT5_WORKER_MTLS_ENABLED=true` only after commissioning the compatible control plane and dedicated runtime mTLS endpoint, with a private persistent `AGNT5_WORKER_SESSION_DIR`. A worker already pinned to mTLS cannot silently fall back to bearer authentication.

## [0.10.0] - 2026-09-13

### Changed

- Run and stream calls share a five-minute response wait by default. Use
  `WithWaitTimeout` to choose a whole-millisecond wait from zero to 24 hours;
  zero returns immediately after acceptance. This requires gateway support for
  `X-AGNT5-Wait-Timeout-Ms` and does not change the workflow execution deadline.
- `Run` returns accepted pending receipts without additional status polling.
  `StreamEvents` exposes `stream.wait_expired` and `stream.detached`, while
  chunk-only `Stream` returns a `RunError` containing the run ID when waiting
  ends. Accepted work continues; use the run ID to retrieve status and results.
- Response wait and HTTP deadlines are separate. The default HTTP deadline
  allows the requested wait plus ten seconds, or the configured client timeout
  if longer. `WithRunTimeout` and the caller's context can set an earlier limit.

### Removed

- Remove `Client.BatchStream` and `BatchStreamEvent` with the retired
  `/batch/stream` gateway endpoint. Migrate callers to `Batch` and
  `GetBatchStatus`; existing callers using the removed symbols must update.

## [0.9.0] - 2026-09-12

### Added

- Context-aware `NewSlogHandler` forwarding, preserving the application's local
  handler, groups, and level filtering (AGNT5-1079).
- OTLP invocation, step, and model spans with run and log correlation; preserve
  W3C parents and runtime pull-job trace IDs, record handler errors/panics, and
  drain logs and traces together during worker shutdown (AGNT5-1079).
- Enable trace export when a shared or trace-specific OTLP endpoint is set;
  include canonical workspace/project/deployment tags on every span. Built-in
  judge models and nested panics retain their trace attribution (AGNT5-1079).

## [0.8.0] - 2026-09-11

### Fixed

- Include canonical `agnt5.app_name` alongside the existing application-name resource attribute in OTLP logs (AGNT5-1079).

### Changed

- Workers now default to `pull` when `AGNT5_WORKER_MODE` is unset or empty.
  Explicit `push` remains supported; set it before upgrading if your worker
  relies on coordinator-push dispatch (AGNT5-1100).

## [0.7.1] - 2026-09-08

### Added

- Observe pull-slot lifecycle, activation RPCs, and durable business execution
  with opt-in core metrics logs.
- Negotiate server-driven pull-slot scaling while retaining the existing
  local ramp and idle-retirement policy with older runtimes.

### Fixed

- Preserve causal state snapshots and exact retries after uncertain writes.
- Retire server-hinted surplus slots concurrently.
- Keep a healthy pull session polling after the runtime definitively rejects a
  stale or already-terminal completion instead of retrying and reconnecting.

## [0.7.0] - 2026-09-04

### Added

- Export application and component lifecycle logs through OTLP with AGNT5
  resource and run attributes.

## [0.6.0] - 2026-09-03

### Added

- Add deterministic `TaskWithKey` identities for parallel, reordered, and
  repeated same-name durable work.
- Add progressive `SKILL.md` discovery and loading, ordered `AGENTS.md`
  guidance, automatic agent sandbox tools, and bundled skill resource
  materialization.
- Add an additive sandbox workspace deletion capability, including HTTP and
  concurrency-safe in-memory implementations.

### Fixed

- Preserve ordered component and activation lifecycle records when pull
  workflows flush concurrent durable boundaries.
- Send Gemini function declarations, parse returned function calls, and replay
  tool results with their call identifiers and thought signatures intact.

## [0.5.0] - 2026-09-02

### Changed

- Durable activations are now the step boundary records. When the runtime
  negotiates `durable_activation_v1`, the SDK no longer emits its own
  `workflow.step.*`, `lm.*`, `tool_call.*`, or child `agent.*` lifecycle
  events for STEP, TIMER, MODEL, TOOL, and CHILD activations; the runtime
  journals one kind-named record per side from the activation RPCs. The SDK
  now supplies `display_name` and a JSON `input_data` (capped at 64 KiB) on
  `BeginActivation`, `latency_ms` on `FailActivation`, and `cached_tokens` in
  model usage. A replayed activation emits nothing.
- Events emitted inside a durable activation (nested activations, `Task`
  `function.*` events, model stream deltas, child-agent iteration events)
  now use the activation ID as their parent correlation ID, so they attach to
  the journal record instead of the enclosing component.
- Regenerated `internal/pb/api/v1/engine.pb.go` from the updated SDK proto;
  the `Activation*Record` / `ActivationJournalRecord` messages were removed.
- Trace assertions (`LMCalls`, `MaxTokens`, `MaxLMCalls`, `NoErrors`) now
  match the runtime's `lm.completed` / `lm.failed` event names, and
  `StepMemoized` also accepts a record whose `decision` is `replay`.

Legacy (non-durable) contexts, HITL, top-level `agent.*` / `function.*`
dispatch lifecycle, and stream deltas are unchanged.

### Fixed

- Pin the runtime-authored assignment commit offset on lifecycle records so
  append-time lease fencing can bridge projection lag immediately after a
  pull claim.

## [0.4.1] - 2026-08-24

### Added

- Add the remote worker bootstrap identity lifecycle and negotiate managed
  worker authentication and transport security from the bootstrap profile.

### Fixed

- Print the registered Go component tree, project dashboard URL, and
  coordinator connection lifecycle during `agnt5 dev` startup.

## [0.4.0] - 2026-08-08

### Added

- Add durable activation V1 bindings, capability negotiation, deployment
  artifact fencing, and replay-safe tool, model, timer, and delegated-child
  execution.
- Preserve execution lease authority and renew both push and pull worker
  leases.
- Expose invocation idempotency keys and wait for durably detached runs to be
  accepted by the runtime.

### Changed

- Grow pull polling capacity as jobs become active, retire surplus idle
  pollers, and report the live desired slot count while preserving the
  runtime-provided idle floor.
- Serialize streaming sends through the writer actor.

### Fixed

- Retry transient exact activation writes and preserve required child errors.
- Skip completed durable sleeps during replay and preserve activation events
  across pull pauses.

## [0.3.1] - 2026-07-31

### Fixed

- Return distinct workerless authentication errors for missing signature
  headers, unsupported signature versions, malformed or expired timestamps,
  and invalid HMAC values.
- Require the workerless signature version header for signed invocations.

## [0.3.0] - 2026-07-31

### Added

- Add concurrent batch evaluation, response helpers, typed scorer specs, and
  versioned evaluator presets matching the Python and TypeScript SDKs.
- Add the complete AGNT5 built-in scorer catalog: 25 deterministic scorers and
  five LLM-as-judge scorers.
- Add trace assertions, tool-trajectory helpers, typed trace/session artifacts,
  scorer field bindings, and typed scorer errors.
- Advertise built-in scorers from pull workers and execute them before custom
  component lookup, while reserving built-in names from custom registration.
- Validate deterministic scorer behavior against the shared cross-language
  golden fixture.

## [0.2.3] - 2026-07-30

### Fixed

- Continue HITL workflow and `wait_for_user_*` lifecycle spans across resume
  dispatches, while keeping replayed durable steps out of the logical trace
  tree.

## [0.2.2] - 2026-07-29

### Fixed

- Emit agent, iteration, model, and tool lifecycle events with stable
  correlation IDs, explicit parent relationships, and canonical component
  metadata so durable traces retain their execution hierarchy.
- Isolate derived execution correlation while preserving shared event, state,
  checkpoint, and human-in-the-loop context across nested and parallel work.

## [0.2.1] - 2026-07-26

### Added

- Add schema-driven agent state support and parallel execution coverage.

### Fixed

- Preserve fenced pull completion and deterministic trace ordering across
  concurrent agent and tool execution.

## [0.2.0] - 2026-07-25

### Added

- Standalone GitHub-hosted release validation for the Go SDK module.
- Native release automation based on semantic GitHub Release tags.
- Pull workers now use typed lease, session, and attempt authority for
  completion, renewal, and session replacement.

### Fixed

- Reject multi-run append batches before mutation and require exact runtime
  outcome cardinality.
- Cancel and join every old pull-session task before reconnecting, preventing
  session overlap and event-writer races.

[Unreleased]: https://github.com/agnt5dev/sdk-go/compare/v0.10.8...HEAD
[0.10.8]: https://github.com/agnt5dev/sdk-go/compare/v0.10.7...v0.10.8
[0.10.7]: https://github.com/agnt5dev/sdk-go/compare/v0.10.6...v0.10.7
[0.10.6]: https://github.com/agnt5dev/sdk-go/compare/v0.10.5...v0.10.6
[0.7.0]: https://github.com/agnt5dev/sdk-go/compare/v0.6.0...v0.7.0
[0.6.0]: https://github.com/agnt5dev/sdk-go/compare/v0.5.0...v0.6.0
[0.5.0]: https://github.com/agnt5dev/sdk-go/compare/v0.4.1...v0.5.0
[0.4.1]: https://github.com/agnt5dev/sdk-go/compare/v0.4.0...v0.4.1
[0.4.0]: https://github.com/agnt5dev/sdk-go/compare/v0.3.1...v0.4.0
[0.3.1]: https://github.com/agnt5dev/sdk-go/compare/v0.3.0...v0.3.1
[0.3.0]: https://github.com/agnt5dev/sdk-go/compare/v0.2.3...v0.3.0
[0.2.3]: https://github.com/agnt5dev/sdk-go/compare/v0.2.2...v0.2.3
[0.2.2]: https://github.com/agnt5dev/sdk-go/compare/v0.2.1...v0.2.2
[0.2.1]: https://github.com/agnt5dev/sdk-go/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/agnt5dev/sdk-go/releases/tag/v0.2.0

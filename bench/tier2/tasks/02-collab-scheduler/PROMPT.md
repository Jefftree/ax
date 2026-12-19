# Task 02: DAG Job Scheduler

Implement a concurrent DAG job scheduler in package `scheduler` across:
- `types.go`: `Status`, `Job`, `Result`, `ErrCycle`, `ErrMissingDep`, `ErrDuplicateJob`.
- `graph.go`: DAG validation (missing dependencies, cycle detection) and dependency tracking.
- `retry.go`: Retry helper running `Job.Fn` up to `MaxRetries + 1` total attempts, stopping immediately on `ctx.Done()`.
- `scheduler.go`: `New(concurrency int) *Scheduler`, `Add(job Job) error`, `Validate() error`, `Run(ctx context.Context) map[string]Result`.

Semantics:
- `concurrency <= 0` defaults to `1`.
- Higher `Priority` runs first among ready jobs (tie-break by lexicographically smaller `ID`).
- Never execute more than `concurrency` jobs simultaneously.
- A job runs only after all its `Deps` succeed.
- If any transitive dependency fails or is skipped, mark the job `StatusSkipped` without running it.
- If `ctx` is canceled while waiting or running, unstarted jobs become `StatusCanceled` and running jobs returning a context error become `StatusCanceled`.
- Standard library only; pass `go test -race ./...`.

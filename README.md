# Toggler OpenFeature provider for Go

Evaluates Toggler feature flags in-process, through [OpenFeature](https://openfeature.dev/docs/reference/sdks/server/go/). The provider keeps a snapshot of one environment's flags and either polls the server for changes or streams them. Evaluation never does I/O, never panics, and keeps working when the server is unreachable.

```go
provider, err := toggler.New(toggler.Options{
	BaseURL: "https://flags.example.com",
	SDKKey:  os.Getenv("TOGGLER_SDK_KEY"),
})
if err != nil {
	log.Fatal(err) // only for missing or contradictory options
}
// Don't wait: if the server can't be reached, the app starts anyway
// and the provider becomes READY once it gets a snapshot.
openfeature.SetProvider(provider)

client := openfeature.NewDefaultClient()
enabled := client.Boolean(ctx, "new-checkout", false, openfeature.EvaluationContext{})
```

`openfeature.SetProviderAndWait` returns an error when the first snapshot can't be fetched. If you call it, treat that error as non-fatal: the provider keeps retrying in the background.

## Quickstart

See a Go app pick up a flag change within seconds, and keep its values while the server is down. You need Docker, Go 1.26 and `curl`.

**1. Start the server.** In a clone of [toggler](https://github.com/biganashvili/toggler):

```sh
docker compose up --build -d
until curl -fs localhost:8080/readyz >/dev/null; do sleep 1; done
```

**2. Create a flag and an SDK key** through the REST API. Create the first admin, log in, then create a project, an environment and a flag:

```sh
curl -fsS localhost:8080/api/v1/setup -H 'Content-Type: application/json' \
  -d '{"email":"admin@example.com","password":"change-me-please"}'
curl -fsS -c cookies.txt localhost:8080/api/v1/auth/login -H 'Content-Type: application/json' \
  -d '{"email":"admin@example.com","password":"change-me-please"}'

api() { curl -fsS -b cookies.txt -H 'Content-Type: application/json' "$@"; echo; }
api localhost:8080/api/v1/projects -d '{"key":"shop"}'
api localhost:8080/api/v1/projects/shop/environments -d '{"key":"dev"}'
api localhost:8080/api/v1/projects/shop/flags -d '{"key":"new-checkout","type":"boolean","value":false}'
api -X POST localhost:8080/api/v1/projects/shop/environments/dev/sdk-keys
```

The last command prints the SDK key as `"key":"ffs_..."`. It is shown only once.

**3. Run the example.** In a clone of this repository:

```sh
TOGGLER_SDK_KEY=ffs_... go run ./examples/quickstart
```

`TOGGLER_URL` (default `http://localhost:8080`) and `TOGGLER_FLAG` (a boolean flag, default `new-checkout`) point it elsewhere. It prints the flag at once, then every 10 seconds:

```text
10:15:02.114  new-checkout = false  (STATIC; provider READY)  PROVIDER_READY
```

**4. Change the flag.** In the first terminal:

```sh
api -X PUT localhost:8080/api/v1/projects/shop/flags/new-checkout/values/dev \
  -d '{"value":true,"expected_revision":1}'
```

The example prints the change as soon as the stream delivers it, usually within a second:

```text
10:15:20.530  new-checkout = true  (STATIC; provider READY)  PROVIDER_CONFIGURATION_CHANGED [new-checkout]
```

To change it again, send the `revision` the last answer gave as `expected_revision`.

**5. Stop the server.**

```sh
docker compose stop server
```

The example keeps printing `new-checkout = true`. The provider logs its failed reconnects, and after the third, about 10 seconds in, it falls back to polling. After 5 minutes without contact it reports `PROVIDER_STALE`, still serving the last value.

Start the server again with `docker compose start server`. If the provider had fallen back, its next poll, within a minute, brings it up to date, and `PROVIDER_READY` if it had gone stale. It polls every 30 seconds until it reopens the stream, within 5 minutes.

While the repositories are private, Go needs `GOPRIVATE=github.com/biganashvili/*` and Git access to GitHub to fetch modules.

## Options

| Option | Default | |
|---|---|---|
| `BaseURL`, `SDKKey` | required | The server and an environment's SDK key. |
| `Mode` | `ModePolling` | `ModeStreaming` keeps a stream open, so changes, such as a kill switch, arrive within seconds. |
| `PollInterval` | 30s | How often to check for changes. Minimum 5s. |
| `Bootstrap` | none | A snapshot in the `GET /sdk/v1/flags` format. It makes the provider READY at once, before the first fetch. |
| `BootstrapFile` | none | The path of a file holding such a snapshot. |
| `RequestTimeout` | 10s | The limit for one request. |
| `StaleAfter` | 5m | How long without a successful fetch before `PROVIDER_STALE`. |
| `DisableUsageReporting` | `false` | Set it to stop reporting how often each flag is evaluated. |
| `HTTPClient` | a new `http.Client` | For proxies and custom TLS. |
| `Logger` | `slog.Default()` | Where the provider logs. It never writes to stdout itself. |

## Behaviour

| Situation | Result |
|---|---|
| The flag exists with the requested type | Its value, reason `STATIC` |
| The type differs (a number with a fraction counts as no integer) | The code default, `TYPE_MISMATCH` |
| The flag isn't in the snapshot | The code default, `FLAG_NOT_FOUND` |
| No snapshot yet | The code default, `PROVIDER_NOT_READY` |

- **Start-up:** with a bootstrap the provider is READY at once. Without one it waits for a snapshot, fetched or streamed, for at most `RequestTimeout`. If that fails, the provider is in ERROR with a `PROVIDER_ERROR` event, and retries until it gets a snapshot, which brings `PROVIDER_READY`.
- **Polling:** sends `If-None-Match`, so an unchanged snapshot costs a `304`. After a failure the provider keeps its snapshot and retries with exponential backoff and jitter, between 1s and 60s.
- **Streaming:** the provider keeps `/sdk/v1/stream` open and resumes with `Last-Event-ID` after a drop. It reconnects if neither an event nor a heartbeat arrives for 60s, backing off with jitter. After 3 failed reconnects in a row it polls at `PollInterval` and tries the stream again every 5 minutes.
- **Staleness:** after `StaleAfter` without a successful fetch or a stream event or heartbeat, it emits `PROVIDER_STALE` and keeps serving the last snapshot. The next success brings `PROVIDER_READY`.
- **Changes:** a new snapshot that differs emits `PROVIDER_CONFIGURATION_CHANGED` naming the flags that were added, removed or changed.
- **Rejected key (`401`):** the provider logs an error, emits `PROVIDER_ERROR`, keeps the last snapshot, and retries every 5 minutes.
- **Usage:** the provider counts evaluations of each flag in the snapshot, at most 10,000 flags, and sends the counts to `/sdk/v1/usage` every minute and on `Shutdown`. If a report fails, it logs a warning and drops that minute's counts: it never retries them or keeps them, so an unreachable server costs no memory. Shutdown waits at most `RequestTimeout` for the last report.

## Conformance

The provider passes the Toggler conformance suite in CI (`.github/workflows/ci.yml`). To run the suite locally against the test adapter:

```sh
go run ./conformance/adapter -addr 127.0.0.1:7000 &
docker run --rm --network host ghcr.io/biganashvili/toggler-conformance \
  run --adapter http://127.0.0.1:7000
```

## License

Apache 2.0.

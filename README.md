# Toggler OpenFeature provider for Go

Evaluates Toggler feature flags in-process, through [OpenFeature](https://openfeature.dev/docs/reference/sdks/server/go/). The provider keeps a snapshot of one environment's flags and polls the server for changes. Evaluation never does I/O, never panics, and keeps working when the server is unreachable.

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

## Options

| Option | Default | |
|---|---|---|
| `BaseURL`, `SDKKey` | required | The server and an environment's SDK key. |
| `PollInterval` | 30s | How often to check for changes. Minimum 5s. |
| `Bootstrap` | none | A snapshot in the `GET /sdk/v1/flags` format. It makes the provider READY at once, before the first fetch. |
| `BootstrapFile` | none | The path of a file holding such a snapshot. |
| `RequestTimeout` | 10s | The limit for one request. |
| `StaleAfter` | 5m | How long without a successful fetch before `PROVIDER_STALE`. |
| `HTTPClient` | a new `http.Client` | For proxies and custom TLS. |
| `Logger` | `slog.Default()` | Where the provider logs. It never writes to stdout itself. |

## Behaviour

| Situation | Result |
|---|---|
| The flag exists with the requested type | Its value, reason `STATIC` |
| The type differs (a number with a fraction counts as no integer) | The code default, `TYPE_MISMATCH` |
| The flag isn't in the snapshot | The code default, `FLAG_NOT_FOUND` |
| No snapshot yet | The code default, `PROVIDER_NOT_READY` |

- **Start-up:** with a bootstrap the provider is READY at once. Without one it fetches a snapshot. If that fails, the provider is in ERROR with a `PROVIDER_ERROR` event, and retries until it gets a snapshot, which brings `PROVIDER_READY`.
- **Polling:** sends `If-None-Match`, so an unchanged snapshot costs a `304`. After a failure the provider keeps its snapshot and retries with exponential backoff and jitter, between 1s and 60s.
- **Staleness:** after `StaleAfter` without a successful fetch it emits `PROVIDER_STALE` and keeps serving the last snapshot. The next success brings `PROVIDER_READY`.
- **Changes:** a new snapshot that differs emits `PROVIDER_CONFIGURATION_CHANGED` naming the flags that were added, removed or changed.
- **Rejected key (`401`):** the provider logs an error, emits `PROVIDER_ERROR`, keeps the last snapshot, and retries every 5 minutes.

## Conformance

The provider passes the Toggler conformance suite in CI (`.github/workflows/ci.yml`). Streaming and usage reporting are not supported yet. To run the suite locally against the test adapter:

```sh
go run ./conformance/adapter -addr 127.0.0.1:7000 &
docker run --rm --network host ghcr.io/biganashvili/toggler-conformance \
  run --adapter http://127.0.0.1:7000 --only <scenarios>
```

The CI workflow lists the scenarios that apply so far.

## License

Apache 2.0.

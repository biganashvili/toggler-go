// Command quickstart shows the provider at work: it prints a flag's value
// and every change to it, as it happens, and keeps going while the server is
// away. See "Quickstart" in the README.
//
//	TOGGLER_SDK_KEY=ffs_... go run ./examples/quickstart
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"time"

	toggler "github.com/biganashvili/toggler-go"
	"github.com/open-feature/go-sdk/openfeature"
)

func main() {
	key := os.Getenv("TOGGLER_SDK_KEY")
	if key == "" {
		log.Fatal("set TOGGLER_SDK_KEY to an environment's SDK key")
	}
	url := envOr("TOGGLER_URL", "http://localhost:8080")
	flag := envOr("TOGGLER_FLAG", "new-checkout")

	provider, err := toggler.New(toggler.Options{
		BaseURL: url,
		SDKKey:  key,
		Mode:    toggler.ModeStreaming, // changes arrive within seconds
	})
	if err != nil {
		log.Fatal(err)
	}
	client := openfeature.NewDefaultClient()
	show := func(why string) {
		d, _ := client.BooleanValueDetails(context.Background(), flag, false, openfeature.EvaluationContext{})
		detail := string(d.Reason)
		if d.ErrorCode != "" {
			detail += ", " + string(d.ErrorCode)
		}
		fmt.Printf("%s  %s = %v  (%s; provider %s)  %s\n",
			time.Now().Format("15:04:05.000"), flag, d.Value, detail, client.State(), why)
	}

	// Print on every provider event: a change, going stale, coming back.
	for _, typ := range []openfeature.EventType{
		openfeature.ProviderReady, openfeature.ProviderConfigChange,
		openfeature.ProviderStale, openfeature.ProviderError,
	} {
		cb := func(d openfeature.EventDetails) {
			why := string(typ)
			if len(d.FlagChanges) > 0 {
				why += fmt.Sprintf(" %v", d.FlagChanges)
			}
			show(why)
		}
		openfeature.AddHandler(typ, &cb)
	}

	// Register without waiting: the app starts even if the server is down.
	if err := openfeature.SetProvider(provider); err != nil {
		log.Fatal(err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	tick := time.NewTicker(10 * time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			openfeature.Shutdown()
			return
		case <-tick.C:
			show("(every 10s)")
		}
	}
}

func envOr(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

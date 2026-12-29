<p align="center">
  <a href="https://github.com/usedataplot/dataplot-go">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/usedataplot/dataplot-go/main/.github/assets/logo-on-dark.png">
      <img alt="DataPlot" src="https://raw.githubusercontent.com/usedataplot/dataplot-go/main/.github/assets/logo-on-light.png" width="260">
    </picture>
  </a>
</p>

<h1 align="center">DataPlot for Go</h1>

<p align="center">Record what happens in your backend, such as payments and jobs.</p>

<p align="center">
  <a href="https://github.com/usedataplot/dataplot-go/actions/workflows/ci.yml"><img alt="Tests" src="https://img.shields.io/github/actions/workflow/status/usedataplot/dataplot-go/ci.yml?branch=main&style=flat-square&label=tests&labelColor=1f2937"></a>
  <a href="https://github.com/usedataplot/dataplot-go"><img alt="No dependencies" src="https://img.shields.io/badge/dependencies-0-5e6ad2?style=flat-square&labelColor=1f2937"></a>
  <a href="https://github.com/usedataplot/dataplot-go/blob/main/LICENSE"><img alt="MIT license" src="https://img.shields.io/badge/license-MIT-5e6ad2?style=flat-square&labelColor=1f2937"></a>
</p>

> **Early days.** DataPlot is in development and not open to everybody yet. Until 1.0, a new minor version
> may change the API. The [changelog](https://github.com/usedataplot/dataplot-go/blob/main/CHANGELOG.md) says what to do then.

- **Made for many people at once.** Every event says who it is about, so requests never mix.
- **Out of the way.** Events are sent in batches in the background, and nothing panics or blocks.
- **Reliable.** Failed requests are retried, and events are never counted twice.
- **No dependencies.** Only the standard library. Needs Go 1.22 or later.

## Install

```sh
go get github.com/usedataplot/dataplot-go
```

## Quick start

The key and the host are on the setup page of your project.

```go
package main

import (
	"context"
	"os"

	dataplot "github.com/usedataplot/dataplot-go"
)

func main() {
	client := dataplot.New(dataplot.Options{
		APIKey: os.Getenv("DATAPLOT_KEY"),
		Host:   "https://…",
	})
	defer client.Shutdown(context.Background()) // or the last events are lost

	client.User("user_123").Track("invoice_paid", dataplot.Properties{"amount": 49})
}
```

There is a [small server](https://github.com/usedataplot/dataplot-go/blob/main/example/main.go) to try it in.

## Who did it

A server works for many people at once, so every event says who it is about.

```go
host, _, _ := net.SplitHostPort(r.RemoteAddr)
who := client.Person(dataplot.Who{
	UserID:    userID,
	IP:        host,
	UserAgent: r.UserAgent(),
})
who.TrackEvent(dataplot.Event{Name: "Checkout completed", Description: "The payment went through"})
```

`IP` and `UserAgent` are the person's, not your server's. DataPlot reads the country, browser and system from
them, and stores the address itself only if the project's data policy says so.

**Consent is yours to check here.** A server cannot ask anybody, so track only what you may.
Somebody whose country is not known gets the project's rules for Europe.

## Methods

| Method | Does |
|---|---|
| `client.User(userID)`, `client.Person(who)` | Who the next events are about |
| `.Track(event, properties)` | Records an event by its ID |
| `.TrackEvent(event)` | Records one with a name and a description |
| `.Identify(userID, traits)` | Says more about them |
| `.Group(groupID, traits)` | Puts them in a group |
| `.Reset()` | Forgets who they are, to use the value for somebody else |
| `client.Flush(ctx)` | Sends everything waiting now, and waits for it |
| `client.Shutdown(ctx)` | Sends what is left and stops |
| `client.Configure(options)`, `client.Debug(on)` | Changes options, or logs what the SDK does |

A client is safe to use from many goroutines. One is enough for a program.

## Options

| Option | Default |  |
|---|---|---|
| `APIKey` | required | A project's write key. It can only send events |
| `Host` | required | The address events are sent to. The setup page in DataPlot shows yours |
| `Blocked` | none | Properties with these names never leave your server, at any depth |
| `Context` |  | Sent with every event, such as `app_version` |
| `FlushAt` | `20` | Send once this many events are waiting (at most 500) |
| `FlushInterval` | `5 * time.Second` | Send waiting events after this long |
| `MaxQueueSize` | `1000` | Most events kept while offline; the oldest are dropped first |
| `Timeout` | `10 * time.Second` | Give up on a request after this long and retry it |
| `Debug` | `false` | Log what the SDK does |
| `Logger` | `log.Default()` | Where it logs |

## How it sends

- Sends batches of up to 500 events to `POST {host}/v1/events`.
- Retries `5xx`, `408`, `429` (after `Retry-After`) and network errors with exponential backoff and jitter,
  keeping each event's `event_id` so the server can deduplicate. `413` splits the batch, `401` stops
  sending until `Configure` gives a new key, `402` drops the batch and pauses for five minutes, and
  other `4xx` drop it.
- Waiting events are only in memory. Sending happens in one goroutine.

## Other platforms

There are SDKs for [browsers](https://github.com/usedataplot/dataplot-web),
[Node.js](https://github.com/usedataplot/dataplot-server),
[Python](https://github.com/usedataplot/dataplot-python),
[PHP](https://github.com/usedataplot/dataplot-php),
[Ruby](https://github.com/usedataplot/dataplot-ruby),
[Java](https://github.com/usedataplot/dataplot-java),
[.NET](https://github.com/usedataplot/dataplot-dotnet), [React
Native](https://github.com/usedataplot/dataplot-react-native),
[Swift](https://github.com/usedataplot/dataplot-swift),
[Kotlin](https://github.com/usedataplot/dataplot-kotlin),
[Flutter](https://github.com/usedataplot/dataplot-flutter),
[Unity](https://github.com/usedataplot/dataplot-unity) and [Unreal
Engine](https://github.com/usedataplot/dataplot-unreal) too.

## Help and contributing

Found a bug, or missing something? [Open an issue](https://github.com/usedataplot/dataplot-go/issues).
Pull requests are welcome: [how to contribute](https://github.com/usedataplot/dataplot-go/blob/main/CONTRIBUTING.md).
What changed in each version is in the [changelog](https://github.com/usedataplot/dataplot-go/blob/main/CHANGELOG.md).

## License

[MIT](https://github.com/usedataplot/dataplot-go/blob/main/LICENSE)

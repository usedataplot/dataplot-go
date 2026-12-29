// DATAPLOT_KEY=dp_… DATAPLOT_HOST=https://… go run ./example
package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"time"

	"github.com/usedataplot/dataplot-go"
)

func main() {
	client := dataplot.New(dataplot.Options{
		APIKey: os.Getenv("DATAPLOT_KEY"),
		Host:   os.Getenv("DATAPLOT_HOST"),
		Debug:  true,
	})

	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		ip, _, _ := net.SplitHostPort(r.RemoteAddr)
		// Use the ID of whoever is signed in here.
		visitor := client.Person(dataplot.Who{UserID: "user_123", IP: ip, UserAgent: r.UserAgent()})
		visitor.TrackEvent(dataplot.Event{
			Name:       "Invoice opened",
			Properties: dataplot.Properties{"path": r.URL.Path},
		})
		fmt.Fprintln(w, "Recorded. The log shows when it is sent.")
	})
	go func() {
		fmt.Println("Open http://localhost:3000")
		log.Fatal(http.ListenAndServe("localhost:3000", nil))
	}()

	stop, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()
	<-stop.Done()

	// Or the last events are lost.
	soon, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = client.Shutdown(soon)
}

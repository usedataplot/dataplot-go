package dataplot

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

type object = map[string]any

// fakeServer stands in for the ingestion service: it remembers every batch, and answers in turn.
type fakeServer struct {
	*httptest.Server
	mu      sync.Mutex
	batches [][]object
	keys    []string
}

func setup(t *testing.T, options Options, answers ...int) (*fakeServer, *Client) {
	t.Helper()
	server := &fakeServer{}
	server.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct{ Events []object }
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || r.URL.Path != "/v1/events" {
			t.Errorf("%s: %v", r.URL, err)
		}
		server.mu.Lock()
		defer server.mu.Unlock()
		server.batches = append(server.batches, body.Events)
		server.keys = append(server.keys, r.Header.Get("Authorization"))
		status := http.StatusAccepted
		if len(answers) > 0 {
			status, answers = answers[0], answers[1:]
		}
		if status == http.StatusTooManyRequests {
			w.Header().Set("Retry-After", "0")
		}
		w.WriteHeader(status)
		_, _ = io.WriteString(w, `{"accepted":0,"rejected":[{"index":0,"code":"c","message":"m"}]}`)
	}))
	t.Cleanup(server.Close)
	options.APIKey, options.Host = "dp_test", server.URL+"/"
	client := New(options)
	t.Cleanup(func() { _ = client.Shutdown(context.Background()) })
	return server, client
}

func (s *fakeServer) sizes() (sizes []int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, batch := range s.batches {
		sizes = append(sizes, len(batch))
	}
	return sizes
}

func (s *fakeServer) events() []object {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Concat(s.batches...)
}

func (s *fakeServer) names() (names []string) {
	for _, event := range s.events() {
		names = append(names, event["event"].(string))
	}
	return names
}

func (s *fakeServer) waitFor(t *testing.T, count int) {
	t.Helper()
	for until := time.Now().Add(5 * time.Second); time.Now().Before(until); time.Sleep(time.Millisecond) {
		if len(s.events()) >= count {
			return
		}
	}
	t.Fatalf("got %v, want %d events", s.names(), count)
}

func flush(t *testing.T, client *Client) {
	t.Helper()
	if err := client.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func equal(t *testing.T, what string, got, want any) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("%s: got %v, want %v", what, got, want)
	}
}

// What every SDK sends. See the $comment in the fixture.
func TestConformance(t *testing.T) {
	file, err := os.ReadFile("testdata/protocol/fixtures/sdk.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Scenarios []struct {
			Name  string
			Calls []struct {
				Method string
				Args   []any
				Mutate object
			}
			Expect []object
		}
	}
	if err := json.Unmarshal(file, &fixture); err != nil {
		t.Fatal(err)
	}
	uuid := regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
	for _, scenario := range fixture.Scenarios {
		t.Run(scenario.Name, func(t *testing.T) {
			server, client := setup(t, Options{})
			person := client.Person(Who{})
			for _, call := range scenario.Calls {
				var id string
				var properties Properties
				if len(call.Args) > 0 {
					id = call.Args[0].(string)
				}
				if len(call.Args) > 1 {
					properties = call.Args[1].(object)
				}
				switch call.Method {
				case "track":
					person.Track(id, properties)
				case "identify":
					person.Identify(id, properties)
				case "group":
					person.Group(id, properties)
				case "reset":
					person.Reset()
				default:
					t.Skip("whether to record somebody is for your own code to know")
				}
				for name, value := range call.Mutate {
					properties[name] = value
				}
			}
			flush(t, client)
			events := server.events()
			if len(events) != len(scenario.Expect) {
				t.Fatalf("got %v", server.names())
			}
			ids := map[string]any{}
			seen := map[any]bool{}
			for index, event := range events {
				check(t, fmt.Sprintf("events[%d]", index), event, scenario.Expect[index], ids)
				if !uuid.MatchString(event["event_id"].(string)) || seen[event["event_id"]] {
					t.Errorf("event_id %v", event["event_id"])
				}
				seen[event["event_id"]] = true
				for _, field := range []string{"timestamp", "sent_at"} {
					if _, err := time.Parse(time.RFC3339, event[field].(string)); err != nil {
						t.Error(err)
					}
				}
				about := event["context"].(object)
				equal(t, "library", about["library"], "dataplot-go")
				equal(t, "library_version", about["library_version"], Version)
			}
		})
	}
}

func check(t *testing.T, path string, got, want any, ids map[string]any) {
	t.Helper()
	if text, ok := want.(string); ok && text == "$absent" {
		equal(t, path, got, nil)
		return
	} else if ok && strings.HasPrefix(text, "$anonymous_id") {
		if known, ok := ids[text]; ok {
			equal(t, path, got, known)
			return
		}
		for _, other := range ids {
			if got == other {
				t.Errorf("%s must differ from the other IDs", path)
			}
		}
		if got == nil {
			t.Errorf("%s is missing", path)
		}
		ids[text] = got
		return
	}
	if fields, ok := want.(object); ok {
		has, _ := got.(object)
		for name, value := range fields {
			check(t, path+"."+name, has[name], value, ids)
		}
		return
	}
	equal(t, path, got, want)
}

func TestKeepsPeopleApart(t *testing.T) {
	server, client := setup(t, Options{Context: Properties{"app_version": "1.2.0"}})
	ada := client.Person(Who{UserID: "ada", IP: "203.0.113.7", UserAgent: "Firefox"})
	ada.Group("acme", nil)
	client.User("bob").Track("b", nil)
	ada.TrackEvent(Event{Name: "Invoice paid!", Properties: Properties{"amount": 49}})
	flush(t, client)
	events := server.events()
	equal(t, "bob", events[1]["user_id"], "bob")
	equal(t, "bob's anonymous ID", events[1]["anonymous_id"], nil)
	equal(t, "bob's group", events[1]["context"].(object)["group_id"], nil)
	equal(t, "event", events[2]["event"], "invoice_paid")
	equal(t, "context", events[2]["context"], object{
		"group_id": "acme", "event_name": "Invoice paid!", "ip": "203.0.113.7",
		"user_agent": "Firefox", "app_version": "1.2.0", "platform": "server",
		"library": "dataplot-go", "library_version": Version,
	})
}

func TestBlockedPropertiesDoNotLeave(t *testing.T) {
	server, client := setup(t, Options{Blocked: []string{"Email"}})
	type contact struct {
		Email string `json:"email"`
		Role  string `json:"role"`
	}
	client.User("ada").Identify("ada", Properties{
		"email": "a", "id": int64(9007199254740993), "contacts": []contact{{"b", "owner"}},
	})
	flush(t, client)
	equal(t, "properties", server.events()[0]["properties"], object{
		"id": 9007199254740993.0, "contacts": []any{object{"role": "owner"}},
	})
}

type broken struct{}

func (broken) MarshalJSON() ([]byte, error) { panic("broken") }

func TestNeverBreaksTheApp(t *testing.T) {
	server, client := setup(t, Options{})
	person := client.User("ada")
	person.Track("", nil)
	person.Track("function", Properties{"f": func() {}})
	person.Track("panics", Properties{"b": broken{}})
	person.Track("large", Properties{"text": strings.Repeat("x", 40_000)})
	person.Track("deep", Properties{"a": object{"b": object{"c": object{"d": object{"e": 1}}}}})
	person.Track("deeper", Properties{"a": object{"b": object{"c": object{"d": object{"e": object{}}}}}})
	person.Identify("", nil)
	person.Group(strings.Repeat("x", 201), nil)
	flush(t, client)
	equal(t, "names", server.names(), []string{"deep"})
}

func TestSendsByItself(t *testing.T) {
	server, client := setup(t, Options{FlushAt: 2, FlushInterval: 20 * time.Millisecond})
	client.User("ada").Track("alone", nil)
	server.waitFor(t, 1)
	client.Configure(Options{FlushInterval: time.Hour})
	client.User("ada").Track("first", nil)
	client.User("ada").Track("second", nil)
	server.waitFor(t, 3)
}

func TestRetriesWithTheSameID(t *testing.T) {
	for _, status := range []int{500, 408, 429} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			t.Parallel()
			server, client := setup(t, Options{}, status)
			client.User("ada").Track("a", nil)
			flush(t, client)
			server.waitFor(t, 2)
			events := server.events()
			equal(t, "event_id", events[0]["event_id"], events[1]["event_id"])
		})
	}
}

func TestSurvivesALostConnection(t *testing.T) {
	server, client := setup(t, Options{})
	client.Configure(Options{Host: "http://127.0.0.1:1"})
	client.User("ada").Track("a", nil)
	flush(t, client)
	client.Configure(Options{Host: server.URL})
	flush(t, client)
	equal(t, "names", server.names(), []string{"a"})
}

func TestAnswers(t *testing.T) {
	for _, test := range []struct {
		name  string
		first int
		sizes []int
	}{
		{"splits what is too large", 413, []int{3, 2, 1}},
		{"stops when the key is refused", 401, []int{3}},
		{"drops and pauses when the allowance is used up", 402, []int{3}},
		{"drops what cannot help", 400, []int{3}},
		{"does not follow", 302, []int{3}},
	} {
		t.Run(test.name, func(t *testing.T) {
			server, client := setup(t, Options{}, test.first)
			for range 3 {
				client.User("ada").Track("a", nil)
			}
			flush(t, client)
			if test.first == 402 {
				client.User("ada").Track("waits", nil)
			}
			flush(t, client)
			equal(t, "sizes", server.sizes(), test.sizes)
			if test.first == 401 {
				client.Configure(Options{APIKey: "dp_new"})
				flush(t, client)
				equal(t, "keys", server.keys, []string{"Bearer dp_test", "Bearer dp_new"})
			}
		})
	}
}

func TestKeepsTheNewest(t *testing.T) {
	server, client := setup(t, Options{MaxQueueSize: 2})
	for _, name := range []string{"a", "b", "c"} {
		client.User("ada").Track(name, nil)
	}
	flush(t, client)
	equal(t, "names", server.names(), []string{"b", "c"})
}

func TestManyAtOnce(t *testing.T) {
	server, client := setup(t, Options{MaxQueueSize: 10_000})
	var group sync.WaitGroup
	for range 50 {
		group.Add(1)
		go func() {
			defer group.Done()
			for range 50 {
				client.User("ada").Track("a", nil)
			}
		}()
	}
	group.Wait()
	flush(t, client)
	ids := map[any]bool{}
	for _, event := range server.events() {
		ids[event["event_id"]] = true
	}
	equal(t, "events", len(server.events()), 2500)
	equal(t, "different events", len(ids), 2500)
	equal(t, "largest batch is small enough", slices.Max(server.sizes()) <= 500, true)
}

func TestShutdown(t *testing.T) {
	server, client := setup(t, Options{})
	client.User("ada").Track("a", nil)
	if err := client.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	client.User("ada").Track("late", nil)
	flush(t, client)
	equal(t, "names", server.names(), []string{"a"})

	done, cancel := context.WithCancel(context.Background())
	cancel()
	client.sender.sending.Lock()
	defer client.sender.sending.Unlock()
	if err := client.Flush(done); err != context.Canceled {
		t.Errorf("got %v", err)
	}
}

func TestLogs(t *testing.T) {
	var logged bytes.Buffer
	_, client := setup(t, Options{Debug: true, Logger: log.New(&logged, "", 0)})
	client.User("ada").Track("a", nil)
	flush(t, client)
	equal(t, "log", logged.String(), "[dataplot] queued a\n[dataplot] sent 1 events\n[dataplot] rejected a: c, m\n")
}

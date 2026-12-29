// Package dataplot records what happens in your backend, for the person it happened to.
//
//	client := dataplot.New(dataplot.Options{APIKey: "dp_…", Host: "https://…"})
//	defer client.Shutdown(context.Background())
//
//	client.User("user_123").Track("invoice_paid", dataplot.Properties{"amount": 49})
package dataplot

import (
	"context"
	"log"
	"maps"
	"strings"
	"sync"
	"time"
)

// Version of this SDK, sent with every event.
const Version = "0.1.0"

const library = "dataplot-go"

// Properties say more about an event, a person or a group: anything that can be JSON.
type Properties map[string]any

// Options of a client. Only APIKey and Host are required.
type Options struct {
	// APIKey is a project's write key. It can only send events.
	APIKey string
	// Host is the address events are sent to. The setup page in DataPlot shows yours.
	Host string
	// Blocked names properties that never leave your server, at any depth.
	Blocked []string
	// Context is sent with every event, such as {"app_version": "1.2.0"}.
	Context Properties
	// FlushAt sends as soon as this many events are waiting. 20 if zero, and at most 500.
	FlushAt int
	// FlushInterval sends waiting events after this long. 5 seconds if zero.
	FlushInterval time.Duration
	// MaxQueueSize is the most events kept while they cannot be sent. The oldest are dropped
	// first. 1000 if zero.
	MaxQueueSize int
	// Timeout gives up on a request after this long, to retry it. 10 seconds if zero.
	Timeout time.Duration
	// Debug logs what the client does.
	Debug bool
	// Logger is where it logs. The standard logger if nil.
	Logger *log.Logger
}

// Client sends events for many people at once. It is safe for concurrent use, and none of its
// methods panics or returns an error for what could not be sent: analytics must never break or
// slow down the app that uses it.
type Client struct {
	sender *sender

	mu      sync.RWMutex
	blocked map[string]bool
	context Properties
}

// New makes a client. Make one where your app starts, and call Shutdown before it exits.
func New(options Options) *Client {
	client := &Client{sender: newSender()}
	client.Configure(options)
	if !client.sender.isReady() {
		client.sender.warn("New needs an APIKey and a Host: nothing will be sent")
	}
	return client
}

// Configure changes options later. What is zero stays as it was. Use Debug to turn logging off.
func (c *Client) Configure(options Options) {
	c.sender.configure(options)
	c.mu.Lock()
	defer c.mu.Unlock()
	if options.Blocked != nil {
		c.blocked = map[string]bool{}
		for _, name := range options.Blocked {
			c.blocked[strings.ToLower(name)] = true
		}
	}
	if options.Context != nil {
		c.context = maps.Clone(options.Context)
	}
}

// Debug turns logging on or off.
func (c *Client) Debug(on bool) { c.sender.setDebug(on) }

// Flush sends every waiting event now. It returns when that is done, or when ctx is: then the
// sending goes on in the background.
func (c *Client) Flush(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.sender.flush()
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Shutdown sends what is left and stops. Call it before the process exits, or the last events are
// lost. The only error is that of ctx.
func (c *Client) Shutdown(ctx context.Context) error {
	c.sender.close()
	return c.Flush(ctx)
}

// Who an event is about.
type Who struct {
	// UserID is your own ID for them.
	UserID string
	// AnonymousID is for people who are not signed in: any ID you can repeat, such as one from
	// your session.
	AnonymousID string
	// IP is their address, not your server's, to look up their country. DataPlot keeps the address
	// itself only if the project's data policy says so.
	IP string
	// UserAgent of their request, to know their browser and system.
	UserAgent string
}

// User says who the next events are about, by your own user ID.
func (c *Client) User(userID string) *Person { return c.Person(Who{UserID: userID}) }

// Person says who the next events are about, with everything you know from a request. Without any
// ID it is somebody new.
func (c *Client) Person(who Who) *Person {
	if !isID(who.UserID) {
		who.UserID = ""
	}
	if !isID(who.AnonymousID) {
		who.AnonymousID = ""
	}
	if who.UserID == "" && who.AnonymousID == "" {
		who.AnonymousID = newUUID()
	}
	return &Person{client: c, who: who}
}

// Person is one person, for as long as you need them: usually one request.
type Person struct {
	client *Client

	mu    sync.Mutex
	who   Who
	group string
}

// Track records that they did something. The properties may be nil.
func (p *Person) Track(event string, properties Properties) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.emit(event, properties, nil)
}

// Event has a name and a description for your team.
type Event struct {
	// ID is what reports use, so keep it when you change the name. Without one it is made from the
	// name: "Invoice paid" becomes "invoice_paid".
	ID string
	// Name is what people read in DataPlot.
	Name string
	// Description says what it means and when it is sent.
	Description string
	Properties  Properties
}

// TrackEvent records that they did something, with a name and a description for your team.
func (p *Person) TrackEvent(event Event) {
	name := shorten(event.Name, nameLength)
	if event.ID == "" {
		event.ID = toID(name)
	}
	details := Properties{}
	if name != "" {
		details["event_name"] = name
	}
	if description := shorten(event.Description, descriptionLength); description != "" {
		details["event_description"] = description
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.emit(event.ID, event.Properties, details)
}

// Identify says who they are. What they did with this anonymous ID becomes theirs. The traits may
// be nil.
func (p *Person) Identify(userID string, traits Properties) {
	if !isID(userID) {
		p.client.sender.log("ignored Identify with an invalid user ID: %q", userID)
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	// An anonymous ID belongs to one person.
	if p.who.UserID != "" && p.who.UserID != userID {
		p.forget()
	}
	p.who.UserID = userID
	p.emit("$identify", traits, nil)
}

// Group puts them in a group, such as a company. Later events of this person carry it. The traits
// may be nil.
func (p *Person) Group(groupID string, traits Properties) {
	if !isID(groupID) {
		p.client.sender.log("ignored Group with an invalid group ID: %q", groupID)
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.group = groupID
	properties := Properties{}
	maps.Copy(properties, traits)
	properties["group_id"] = groupID
	p.emit("$group", properties, nil)
}

// Reset forgets them and starts a new anonymous ID.
func (p *Person) Reset() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.forget()
}

func (p *Person) forget() {
	p.who.UserID, p.who.AnonymousID, p.group = "", newUUID(), ""
}

func (p *Person) emit(name string, properties, details Properties) {
	sender := p.client.sender
	p.client.mu.RLock()
	blocked, shared := p.client.blocked, p.client.context
	p.client.mu.RUnlock()

	// The ingestion service turns the address and the user agent into a country and a browser, and
	// then only keeps what the project's data policy allows.
	about := Properties{}
	if p.who.IP != "" {
		about["ip"] = p.who.IP
	}
	if p.who.UserAgent != "" {
		about["user_agent"] = p.who.UserAgent
	}
	maps.Copy(about, shared)
	if p.group != "" {
		about["group_id"] = p.group
	}
	maps.Copy(about, details)
	about["library"] = library
	about["library_version"] = Version
	about["platform"] = "server"

	body, err := encode(name, p.who, properties, about, blocked)
	if err != nil {
		sender.log("dropped %q: %v", name, err)
		return
	}
	sender.add(waiting{name: name, body: body})
}

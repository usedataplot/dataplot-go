package dataplot

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

// The same numbers as the ingestion service.
const (
	eventBytes        = 32 * 1024
	bodyBytes         = 1024 * 1024
	batchEvents       = 500
	nameLength        = 200
	maxDepth          = 5
	descriptionLength = 500
	// Room for sent_at and the comma between events, when estimating a request's size.
	overheadBytes = 64
)

const timeFormat = "2006-01-02T15:04:05.000Z"

func now() string { return time.Now().UTC().Format(timeFormat) }

func newUUID() string {
	var id [16]byte
	// It never fails on the systems Go runs on.
	_, _ = rand.Read(id[:])
	id[6] = id[6]&0x0f | 0x40
	id[8] = id[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", id[:4], id[4:6], id[6:8], id[8:10], id[10:])
}

func isID(id string) bool { return id != "" && utf8.RuneCountInString(id) <= nameLength }

// shorten trims text, and keeps at most this many characters.
func shorten(text string, length int) string {
	runes := []rune(strings.TrimSpace(text))
	return string(runes[:min(len(runes), length)])
}

// toID turns "Checkout completed!" into "checkout_completed". Letters of any language stay.
func toID(name string) string {
	words := strings.FieldsFunc(strings.ToLower(name), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsNumber(r)
	})
	return strings.Join(words, "_")
}

type message struct {
	EventID     string          `json:"event_id"`
	Event       string          `json:"event"`
	UserID      string          `json:"user_id,omitempty"`
	AnonymousID string          `json:"anonymous_id,omitempty"`
	Timestamp   string          `json:"timestamp"`
	Properties  json.RawMessage `json:"properties,omitempty"`
	Context     Properties      `json:"context"`
}

// encode makes the event as it is sent, but for sent_at. It is done right away, so later changes
// to the properties by the caller are not sent.
func encode(name string, who Who, properties, about Properties, blocked map[string]bool) (body []byte, err error) {
	defer func() {
		// Such as a MarshalJSON that does not work.
		if reason := recover(); reason != nil {
			err = fmt.Errorf("its properties cannot be sent as JSON: %v", reason)
		}
	}()
	if !isID(name) || strings.TrimSpace(name) == "" {
		return nil, errors.New("an event needs a name of at most 200 characters")
	}
	event := message{
		EventID: newUUID(), Event: name, UserID: who.UserID, AnonymousID: who.AnonymousID,
		Timestamp: now(), Context: about,
	}
	if properties != nil {
		if event.Properties, err = copyProperties(properties, blocked); err != nil {
			return nil, err
		}
	}
	if body, err = marshal(event); err != nil {
		return nil, err
	}
	if len(body)+overheadBytes > eventBytes {
		return nil, fmt.Errorf("it is larger than %d bytes", eventBytes)
	}
	return body, nil
}

// copyProperties is the JSON of them, without the blocked names at any depth. Structs count too, so
// it looks at the JSON and not at the values.
func copyProperties(properties Properties, blocked map[string]bool) (json.RawMessage, error) {
	encoded, err := marshal(properties)
	if err != nil {
		return nil, fmt.Errorf("its properties cannot be sent as JSON: %w", err)
	}
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.UseNumber()
	var plain any
	if err := decoder.Decode(&plain); err != nil {
		return nil, err
	}
	if depth(plain) > maxDepth {
		return nil, fmt.Errorf("its properties are nested more than %d deep", maxDepth)
	}
	if len(blocked) == 0 {
		return encoded, nil
	}
	removeBlocked(plain, blocked)
	return marshal(plain)
}

func depth(value any) int {
	deepest := 0
	switch value := value.(type) {
	case map[string]any:
		for _, child := range value {
			deepest = max(deepest, depth(child))
		}
	case []any:
		for _, child := range value {
			deepest = max(deepest, depth(child))
		}
	default:
		return 0
	}
	return deepest + 1
}

func removeBlocked(value any, blocked map[string]bool) {
	switch value := value.(type) {
	case map[string]any:
		for name, child := range value {
			if blocked[strings.ToLower(name)] {
				delete(value, name)
			} else {
				removeBlocked(child, blocked)
			}
		}
	case []any:
		for _, child := range value {
			removeBlocked(child, blocked)
		}
	}
}

// marshal leaves <, > and & as they are: json.Marshal makes six characters of each.
func marshal(value any) ([]byte, error) {
	var buffer bytes.Buffer
	encoder := json.NewEncoder(&buffer)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err != nil {
		return nil, err
	}
	return bytes.TrimRight(buffer.Bytes(), "\n"), nil
}

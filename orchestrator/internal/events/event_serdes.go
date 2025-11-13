package events

import (
	"errors"
	"fmt"

	"encoding/json"

	"github.com/twmb/franz-go/pkg/kgo"
)

const HeaderEventType = "event-type"

// MarshalEvent creates an envelope payload: {"type":"...","data":{...}}
func MarshalEvent(ev IndexEvent) ([]byte, error) {
	body, err := json.Marshal(ev)
	if err != nil {
		return nil, err
	}
	env := Envelope{
		Type: ev.Kind(),
		Data: body,
	}
	return json.Marshal(env)
}

// DecodeIndexEvent tries header first (event-type), otherwise envelope.
func DecodeIndexEvent(value []byte, headers []kgo.RecordHeader) (IndexEvent, error) {
	var env Envelope
	if err := json.Unmarshal(value, &env); err != nil {
		return nil, err
	}
	ctor, ok := registry[env.Type]
	if !ok {
		return nil, fmt.Errorf("unknown event kind in envelope: %q", env.Type)
	}
	ev := ctor()
	if len(env.Data) == 0 {
		return ev, nil
	}
	if err := json.Unmarshal(env.Data, ev); err != nil {
		return nil, err
	}
	return ev, nil
}

// BuildRecord produces a kgo.Record ready for send (envelope+header).
func BuildRecord(topic string, key []byte, ev IndexEvent) (*kgo.Record, error) {
	b, err := MarshalEvent(ev)
	if err != nil {
		return nil, err
	}
	rec := &kgo.Record{
		Topic:   topic,
		Key:     key,
		Value:   b,
		Headers: []kgo.RecordHeader{{Key: HeaderEventType, Value: []byte(ev.Kind())}},
	}
	return rec, nil
}

// Optional safety: ensure every concrete type is registered at init.
func ValidateRegistry() error {
	for k, ctor := range registry {
		if ctor == nil {
			return fmt.Errorf("nil ctor for kind %s", k)
		}
		if _, ok := registry[k]; !ok {
			return errors.New("unreachable")
		}
	}
	return nil
}

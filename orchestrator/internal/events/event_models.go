package events

import "encoding/json"

type EventKind string

const (
	SourcesAssigned       EventKind = "SourcesAssignedEvent"
	SourcesAssignedFailed EventKind = "SourcesAssignedFailedEvent"
	SourcesAssignedError  EventKind = "SourcesAssignedErrorEvent"
	IndexingFinished      EventKind = "IndexingFinishedEvent"
	IndexingErr           EventKind = "IndexingErrEvent"
	AppendCodeIndex       EventKind = "AppendCodeIndex"
	UpdateAppendSymRef    EventKind = "UpdateAppendSymbolReference"
	UpdateAppendSymSig    EventKind = "UpdateAppendSymbolSignature"
	UpdateCodeIndex       EventKind = "UpdateCodeIndex"
)

type IndexEvent interface {
	Kind() EventKind
}

// ---- concrete payloads (trim to what you actually need) ----

type SourcesAssignedEvent struct {
	Path        string `json:"path"`
	Coordinates string `json:"coordinates"`
	RunID       string `json:"runId"`
}

func (SourcesAssignedEvent) Kind() EventKind { return SourcesAssigned }

type SourcesAssignedFailedEvent struct {
	Path        string `json:"path"`
	Coordinates string `json:"coordinates"`
	RunID       string `json:"runId"`
	Err         string `json:"err"` // serialize exceptions as string
}

func (SourcesAssignedFailedEvent) Kind() EventKind { return SourcesAssignedFailed }

type SourcesAssignedErrorEvent struct {
	Path        string `json:"path"`
	Coordinates string `json:"coordinates"`
	RunID       string `json:"runId"`
	Err         string `json:"err"`
}

func (SourcesAssignedErrorEvent) Kind() EventKind { return SourcesAssignedError }

type IndexingFinishedEvent struct {
	Path  string `json:"path"`
	RunID string `json:"runId"`
}

func (IndexingFinishedEvent) Kind() EventKind { return IndexingFinished }

type IndexingErrEvent struct {
	Path       string `json:"path"`
	Err        string `json:"err"`
	IsTerminal bool   `json:"isTerminal"`
	RunID      string `json:"runId"`
}

func (IndexingErrEvent) Kind() EventKind { return IndexingErr }

// ... add AppendBuffer variants here similarly ...

// ---- registry (kind -> zero value constructor) ----

var registry = map[EventKind]func() IndexEvent{
	SourcesAssigned:       func() IndexEvent { return &SourcesAssignedEvent{} },
	SourcesAssignedFailed: func() IndexEvent { return &SourcesAssignedFailedEvent{} },
	SourcesAssignedError:  func() IndexEvent { return &SourcesAssignedErrorEvent{} },
	IndexingFinished:      func() IndexEvent { return &IndexingFinishedEvent{} },
	IndexingErr:           func() IndexEvent { return &IndexingErrEvent{} },
	// add the Append* as needed
}

// ---- envelope (when using JSON payload discriminator) ----

type Envelope struct {
	Type EventKind       `json:"type"`
	Data json.RawMessage `json:"data"`
}

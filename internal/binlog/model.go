package binlog

import "time"

// EventType represents a high-level binlog event type we expose.
type EventType string

const (
	EventInsert EventType = "insert"
	EventUpdate EventType = "update"
	EventDelete EventType = "delete"
	EventDDL    EventType = "ddl"
	EventOther  EventType = "other"
)

// Event is the serialized-friendly representation delivered to subscribers.
// Rows use a generic slice of values to keep the minimal viable delivery.
type Event struct {
	Type      EventType `json:"type"`
	Database  string    `json:"database,omitempty"`
	Table     string    `json:"table,omitempty"`
	Timestamp int64     `json:"ts"`
	GTID      string    `json:"gtid,omitempty"`
	Filename  string    `json:"filename,omitempty"`
	Position  uint32    `json:"position,omitempty"`
	Rows      [][]any   `json:"rows,omitempty"`
	// For update rows, Rows will typically include pairs: before and after.
}

func nowUnix() int64 { return time.Now().Unix() }

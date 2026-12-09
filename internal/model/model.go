package model

import "time"

type Status string

const (
	StatusOnline       Status = "online"
	StatusWeak         Status = "weak"
	StatusDisconnected Status = "disconnected"
	StatusUnknown      Status = "unknown"
)

type Device struct {
	ID        string            `json:"id"`
	Source    string            `json:"source"`
	Name      string            `json:"name"`
	Kind      string            `json:"kind"`
	Status    Status            `json:"status"`
	Address   string            `json:"address,omitempty"`
	UpdatedAt time.Time         `json:"updated_at"`
	Metadata  map[string]string `json:"metadata,omitempty"`
	Entities  []EntityState     `json:"entities,omitempty"`
}

type EntityState struct {
	EntityID    string         `json:"entity_id"`
	State       string         `json:"state"`
	Attributes  map[string]any `json:"attributes,omitempty"`
	LastChanged *time.Time     `json:"last_changed,omitempty"`
}

type Connection struct {
	ID          string    `json:"id"`
	Source      string    `json:"source"`
	Type        string    `json:"type,omitempty"`
	From        string    `json:"from"`
	To          string    `json:"to"`
	Status      Status    `json:"status"`
	LinkQuality *int      `json:"link_quality,omitempty"`
	SignalDBM   *int      `json:"signal_dbm,omitempty"`
	UpdatedAt   time.Time `json:"updated_at"`
}

type Snapshot struct {
	Devices     []Device     `json:"devices"`
	Connections []Connection `json:"connections"`
	UpdatedAt   time.Time    `json:"updated_at"`
}

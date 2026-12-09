package store

import (
	"sort"
	"sync"
	"time"

	"network-map-backend/internal/model"
)

type Store struct {
	mu          sync.RWMutex
	devices     map[string]model.Device
	connections map[string]model.Connection
	subscribers map[chan model.Snapshot]struct{}
}

func New() *Store {
	return &Store{
		devices:     make(map[string]model.Device),
		connections: make(map[string]model.Connection),
		subscribers: make(map[chan model.Snapshot]struct{}),
	}
}

func (s *Store) ReplaceSource(source string, devices []model.Device, connections []model.Connection) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for id, device := range s.devices {
		if device.Source == source {
			delete(s.devices, id)
		}
	}
	for id, connection := range s.connections {
		if connection.Source == source {
			delete(s.connections, id)
		}
	}
	for _, device := range devices {
		s.devices[device.ID] = device
	}
	for _, connection := range connections {
		s.connections[connection.ID] = connection
	}

	snapshot := s.snapshotLocked()
	for subscriber := range s.subscribers {
		select {
		case subscriber <- snapshot:
		default:
			select {
			case <-subscriber:
			default:
			}
			select {
			case subscriber <- snapshot:
			default:
			}
		}
	}
}

func (s *Store) Snapshot() model.Snapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.snapshotLocked()
}

func (s *Store) Subscribe() (<-chan model.Snapshot, func()) {
	channel := make(chan model.Snapshot, 1)
	s.mu.Lock()
	s.subscribers[channel] = struct{}{}
	channel <- s.snapshotLocked()
	s.mu.Unlock()

	unsubscribe := func() {
		s.mu.Lock()
		delete(s.subscribers, channel)
		close(channel)
		s.mu.Unlock()
	}
	return channel, unsubscribe
}

func (s *Store) snapshotLocked() model.Snapshot {
	devices := make([]model.Device, 0, len(s.devices))
	for _, device := range s.devices {
		devices = append(devices, device)
	}
	connections := make([]model.Connection, 0, len(s.connections))
	for _, connection := range s.connections {
		connections = append(connections, connection)
	}
	sort.Slice(devices, func(i, j int) bool { return devices[i].ID < devices[j].ID })
	sort.Slice(connections, func(i, j int) bool { return connections[i].ID < connections[j].ID })
	return model.Snapshot{Devices: devices, Connections: connections, UpdatedAt: time.Now().UTC()}
}

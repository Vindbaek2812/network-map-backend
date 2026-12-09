package homeassistant

import (
	"context"
	"errors"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"network-map-backend/internal/model"
	"network-map-backend/internal/store"
)

func TestBuildSnapshotIncludesZHAEntitiesAndParentAssociation(t *testing.T) {
	now := time.Now().UTC()
	devices := []registryDevice{
		{ID: "parent", Name: "ZHA Coordinator", Identifiers: [][]string{{"zha", "0x0001"}}},
		{ID: "child", NameByUser: "Motion sensor", ViaDeviceID: "parent", Identifiers: [][]string{{"zha", "0x0002"}}},
		{ID: "other", Name: "Unrelated device", Identifiers: [][]string{{"hue", "bridge"}}},
		{ID: "network", Name: "UniFi Access Point", Connections: [][]string{{"mac", "11:22:33:44:55:66"}}},
	}
	entities := []registryEntity{
		{EntityID: "sensor.coordinator_status", DeviceID: "parent", Platform: "zha"},
		{EntityID: "sensor.motion_linkquality", DeviceID: "child", Platform: "zha"},
		{EntityID: "binary_sensor.motion_occupancy", DeviceID: "child", Platform: "zha"},
		{EntityID: "light.unrelated", DeviceID: "other", Platform: "hue"},
	}
	states := map[string]entityState{
		"sensor.coordinator_status":      {EntityID: "sensor.coordinator_status", State: "on"},
		"sensor.motion_linkquality":      {EntityID: "sensor.motion_linkquality", State: "32"},
		"binary_sensor.motion_occupancy": {EntityID: "binary_sensor.motion_occupancy", State: "off"},
		"light.unrelated":                {EntityID: "light.unrelated", State: "on"},
	}

	gotDevices, gotConnections, owners := buildSnapshot(devices, entities, states, now)
	if len(gotDevices) != 2 {
		t.Fatalf("expected only the two ZHA devices, got %#v", gotDevices)
	}
	var child model.Device
	for _, device := range gotDevices {
		if device.ID == "zha:child" {
			child = device
		}
	}
	if child.Name != "Motion sensor" || child.Status != model.StatusWeak || child.Address != "0x0002" {
		t.Fatalf("unexpected child device: %#v", child)
	}
	if len(child.Entities) != 2 || owners["sensor.motion_linkquality"] != "child" {
		t.Fatalf("ZHA entities were not associated with their device: %#v", child.Entities)
	}
	if len(gotConnections) != 1 || gotConnections[0].Type != "device_association" || gotConnections[0].Status != model.StatusWeak {
		t.Fatalf("expected weak parent association, got %#v", gotConnections)
	}
	if gotConnections[0].LinkQuality == nil || *gotConnections[0].LinkQuality != 32 {
		t.Fatalf("expected link quality 32, got %#v", gotConnections[0].LinkQuality)
	}
}

func TestUnavailableZHAEntitiesMarkDeviceDisconnected(t *testing.T) {
	devices, _, _ := buildSnapshot(
		[]registryDevice{{ID: "plug", Name: "Plug", Identifiers: [][]string{{"zha", "0x1234"}}}},
		[]registryEntity{{EntityID: "switch.plug", DeviceID: "plug"}},
		map[string]entityState{"switch.plug": {EntityID: "switch.plug", State: "unavailable"}},
		time.Now(),
	)
	if len(devices) != 1 || devices[0].Status != model.StatusDisconnected {
		t.Fatalf("expected unavailable ZHA device to be disconnected, got %#v", devices)
	}
}

func TestWebsocketURLConvertsSchemeAndPreservesBasePath(t *testing.T) {
	got, err := websocketURL("https://ha.example.test/home")
	if err != nil {
		t.Fatal(err)
	}
	if got != "wss://ha.example.test/home/api/websocket" {
		t.Fatalf("unexpected websocket URL %q", got)
	}
}

func TestRunConnectionStreamsStateChanges(t *testing.T) {
	upgrader := websocket.Upgrader{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		connection, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer connection.Close()
		if err := connection.WriteJSON(map[string]string{"type": "auth_required"}); err != nil {
			return
		}
		var auth map[string]string
		if err := connection.ReadJSON(&auth); err != nil {
			return
		}
		if auth["access_token"] != "test-token" {
			t.Errorf("unexpected access token %q", auth["access_token"])
			return
		}
		_ = connection.WriteJSON(map[string]string{"type": "auth_ok"})

		for i := 0; i < 4; i++ {
			var command map[string]any
			if err := connection.ReadJSON(&command); err != nil {
				return
			}
			var result any
			switch command["type"] {
			case "config/device_registry/list":
				result = []registryDevice{{ID: "plug", Name: "Plug", Identifiers: [][]string{{"zha", "0x1234"}}}}
			case "config/entity_registry/list":
				result = []registryEntity{{EntityID: "switch.plug", DeviceID: "plug"}}
			case "get_states":
				result = []entityState{{EntityID: "switch.plug", State: "on"}}
			}
			if err := connection.WriteJSON(map[string]any{
				"id": command["id"], "type": "result", "success": true, "result": result,
			}); err != nil {
				return
			}
		}
		_ = connection.WriteJSON(map[string]any{
			"type": "event",
			"event": map[string]any{
				"event_type": "state_changed",
				"data": map[string]any{
					"entity_id": "switch.plug",
					"new_state": map[string]any{"entity_id": "switch.plug", "state": "unavailable"},
				},
			},
		})
		_, _, _ = connection.ReadMessage()
	}))
	defer server.Close()

	data := store.New()
	client := New(server.URL, "test-token", data, log.New(io.Discard, "", 0))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- client.runConnection(ctx, time.Minute)
	}()

	deadline := time.After(3 * time.Second)
	for {
		snapshot := data.Snapshot()
		if len(snapshot.Devices) == 1 && snapshot.Devices[0].Status == model.StatusDisconnected {
			break
		}
		select {
		case <-deadline:
			cancel()
			t.Fatalf("state_changed event did not update device status: %#v", snapshot)
		case <-time.After(10 * time.Millisecond):
		}
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected runConnection to stop on cancellation, got %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Home Assistant connection did not stop after cancellation")
	}
}

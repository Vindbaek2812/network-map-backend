package unifi

import (
	"context"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"network-map-backend/internal/model"
	"network-map-backend/internal/store"
)

func TestPollKeepsDisconnectedClientAndConnection(t *testing.T) {
	var includeClient atomic.Bool
	includeClient.Store(true)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/proxy/network/api/s/default/stat/sta":
			clients := []map[string]any{}
			if includeClient.Load() {
				clients = append(clients, map[string]any{
					"mac": "aa:bb:cc:dd:ee:ff", "name": "Laptop", "ap_mac": "11:22:33:44:55:66",
					"signal": -82,
				})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"data": clients})
		case "/proxy/network/api/s/default/stat/device":
			_ = json.NewEncoder(w).Encode(map[string]any{"data": []map[string]any{
				{"mac": "11:22:33:44:55:66", "name": "Office AP", "state": 1, "type": "uap"},
			}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	data := store.New()
	client := New(server.URL, "user", "pass", "default", data, log.New(io.Discard, "", 0))
	if err := client.poll(context.Background()); err != nil {
		t.Fatalf("initial poll: %v", err)
	}
	initial := data.Snapshot()
	if findDeviceStatus(initial.Devices, "unifi:aabbccddeeff") != "weak" {
		t.Fatalf("expected weak client status, got %#v", initial.Devices)
	}
	if len(initial.Connections) != 1 || initial.Connections[0].Status != "weak" {
		t.Fatalf("expected weak client-to-AP connection, got %#v", initial.Connections)
	}

	includeClient.Store(false)
	if err := client.poll(context.Background()); err != nil {
		t.Fatalf("poll after client disconnect: %v", err)
	}
	afterDisconnect := data.Snapshot()
	if findDeviceStatus(afterDisconnect.Devices, "unifi:aabbccddeeff") != "disconnected" {
		t.Fatalf("expected disconnected client to remain in inventory, got %#v", afterDisconnect.Devices)
	}
	if len(afterDisconnect.Connections) != 1 || afterDisconnect.Connections[0].Status != "disconnected" {
		t.Fatalf("expected disconnected connection to remain visible, got %#v", afterDisconnect.Connections)
	}
}

func TestGetListCanUseOptInSelfSignedTLS(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":[{"mac":"aa:bb:cc:dd:ee:ff"}]}`))
	}))
	defer server.Close()

	client := NewWithTLS(server.URL, "user", "pass", "default", store.New(), log.New(io.Discard, "", 0), true)
	records, err := client.getList(context.Background(), "/devices")
	if err != nil {
		t.Fatalf("getList with explicit TLS opt-in: %v", err)
	}
	if len(records) != 1 || records[0]["mac"] != "aa:bb:cc:dd:ee:ff" {
		t.Fatalf("unexpected controller records: %#v", records)
	}
}

func findDeviceStatus(devices []model.Device, id string) model.Status {
	for _, device := range devices {
		if device.ID == id {
			return device.Status
		}
	}
	return model.StatusUnknown
}

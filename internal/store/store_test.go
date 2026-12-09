package store

import (
	"testing"
	"time"

	"network-map-backend/internal/model"
)

func TestReplaceSourcePreservesOtherSourcesAndPublishes(t *testing.T) {
	data := New()
	updates, unsubscribe := data.Subscribe()
	defer unsubscribe()
	<-updates

	data.ReplaceSource("unifi", []model.Device{{ID: "u-1", Source: "unifi"}}, nil)
	first := <-updates
	if len(first.Devices) != 1 || first.Devices[0].ID != "u-1" {
		t.Fatalf("unexpected first snapshot: %#v", first)
	}

	data.ReplaceSource("zha", []model.Device{{ID: "z-1", Source: "zha"}}, nil)
	<-updates
	data.ReplaceSource("unifi", []model.Device{{ID: "u-2", Source: "unifi"}}, nil)
	latest := <-updates
	if len(latest.Devices) != 2 {
		t.Fatalf("expected both source inventories, got %d devices", len(latest.Devices))
	}
	if latest.Devices[0].ID != "u-2" || latest.Devices[1].ID != "z-1" {
		t.Fatalf("source replacement did not preserve the other source: %#v", latest.Devices)
	}
	if latest.UpdatedAt.Before(time.Now().Add(-time.Minute)) {
		t.Fatalf("snapshot timestamp was not refreshed: %s", latest.UpdatedAt)
	}
}

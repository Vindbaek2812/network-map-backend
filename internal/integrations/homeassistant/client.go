package homeassistant

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	"network-map-backend/internal/model"
	"network-map-backend/internal/store"
)

var errRefresh = errors.New("refreshing Home Assistant registries")

type Client struct {
	baseURL string
	token   string
	store   *store.Store
	logger  *log.Logger
}

type registryDevice struct {
	ID           string     `json:"id"`
	Name         string     `json:"name"`
	NameByUser   string     `json:"name_by_user"`
	Manufacturer string     `json:"manufacturer"`
	Model        string     `json:"model"`
	SWVersion    string     `json:"sw_version"`
	HWVersion    string     `json:"hw_version"`
	ViaDeviceID  string     `json:"via_device_id"`
	Identifiers  [][]string `json:"identifiers"`
	Connections  [][]string `json:"connections"`
}

type registryEntity struct {
	EntityID   string  `json:"entity_id"`
	DeviceID   string  `json:"device_id"`
	Platform   string  `json:"platform"`
	DisabledBy *string `json:"disabled_by"`
}

type entityState struct {
	EntityID    string         `json:"entity_id"`
	State       string         `json:"state"`
	Attributes  map[string]any `json:"attributes"`
	LastChanged string         `json:"last_changed"`
}

type wsEnvelope struct {
	ID      int             `json:"id"`
	Type    string          `json:"type"`
	Success bool            `json:"success"`
	Result  json.RawMessage `json:"result"`
	Error   *struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

func New(baseURL, token string, data *store.Store, logger *log.Logger) *Client {
	return &Client{
		baseURL: strings.TrimRight(baseURL, "/"), token: token,
		store: data, logger: logger,
	}
}

func (c *Client) Run(ctx context.Context, refreshInterval time.Duration) {
	if c.baseURL == "" || c.token == "" {
		c.logger.Printf("Home Assistant integration disabled: HA_URL and HA_TOKEN are required")
		return
	}
	if refreshInterval <= 0 {
		refreshInterval = 5 * time.Minute
	}
	for {
		err := c.runConnection(ctx, refreshInterval)
		if ctx.Err() != nil {
			return
		}
		if !errors.Is(err, errRefresh) {
			c.logger.Printf("Home Assistant connection failed: %v", err)
		}
		delay := 5 * time.Second
		if errors.Is(err, errRefresh) {
			delay = 0
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}

func (c *Client) runConnection(ctx context.Context, refreshInterval time.Duration) error {
	wsURL, err := websocketURL(c.baseURL)
	if err != nil {
		return err
	}
	connection, _, err := websocket.DefaultDialer.DialContext(ctx, wsURL, http.Header{})
	if err != nil {
		return err
	}
	defer connection.Close()
	connection.SetReadLimit(8 << 20)
	_ = connection.SetReadDeadline(time.Now().Add(30 * time.Second))

	var authChallenge struct {
		Type string `json:"type"`
	}
	if err := connection.ReadJSON(&authChallenge); err != nil {
		return fmt.Errorf("read authentication challenge: %w", err)
	}
	if authChallenge.Type != "auth_required" {
		return fmt.Errorf("unexpected Home Assistant WebSocket greeting %q", authChallenge.Type)
	}
	if err := connection.WriteJSON(map[string]string{"type": "auth", "access_token": c.token}); err != nil {
		return fmt.Errorf("send authentication: %w", err)
	}
	var authResponse struct {
		Type    string `json:"type"`
		Message string `json:"message"`
	}
	if err := connection.ReadJSON(&authResponse); err != nil {
		return fmt.Errorf("read authentication response: %w", err)
	}
	if authResponse.Type != "auth_ok" {
		return fmt.Errorf("Home Assistant authentication failed: %s", authResponse.Message)
	}

	var devices []registryDevice
	var entities []registryEntity
	var states []entityState
	pending := make([]json.RawMessage, 0)
	nextID := 1
	for _, command := range []struct {
		message map[string]any
		result  any
	}{
		{map[string]any{"type": "config/device_registry/list"}, &devices},
		{map[string]any{"type": "config/entity_registry/list"}, &entities},
		{map[string]any{"type": "get_states"}, &states},
	} {
		nextPending, err := sendCommand(connection, nextID, command.message, command.result)
		if err != nil {
			return err
		}
		pending = append(pending, nextPending...)
		nextID++
	}

	currentStates := make(map[string]entityState, len(states))
	for _, state := range states {
		currentStates[state.EntityID] = state
	}
	homeAssistantDevices, connections, entityOwners := buildSnapshot(devices, entities, currentStates, time.Now().UTC())
	c.store.ReplaceSource("zha", homeAssistantDevices, connections)

	for _, eventType := range []string{"state_changed"} {
		_, err := sendCommand(connection, nextID, map[string]any{
			"type": "subscribe_events", "event_type": eventType,
		}, nil)
		if err != nil {
			return err
		}
		nextID++
	}
	_ = connection.SetReadDeadline(time.Time{})
	c.logger.Printf("Connected to Home Assistant; loaded %d ZHA devices", len(homeAssistantDevices))

	readResults := make(chan readResult, 1)
	go readMessages(ctx, connection, readResults)
	refreshTimer := time.NewTimer(refreshInterval)
	defer refreshTimer.Stop()

	handleMessage := func(raw json.RawMessage) error {
		var message struct {
			Type  string `json:"type"`
			Event struct {
				EventType string          `json:"event_type"`
				Data      json.RawMessage `json:"data"`
			} `json:"event"`
		}
		if err := json.Unmarshal(raw, &message); err != nil {
			return fmt.Errorf("decode Home Assistant event: %w", err)
		}
		if message.Type != "event" {
			return nil
		}
		switch message.Event.EventType {
		case "state_changed":
			var data struct {
				EntityID string       `json:"entity_id"`
				NewState *entityState `json:"new_state"`
			}
			if err := json.Unmarshal(message.Event.Data, &data); err != nil {
				return fmt.Errorf("decode state change: %w", err)
			}
			if _, relevant := entityOwners[data.EntityID]; !relevant {
				return nil
			}
			if data.NewState == nil {
				delete(currentStates, data.EntityID)
			} else {
				currentStates[data.EntityID] = *data.NewState
			}
			homeAssistantDevices, connections, _ = buildSnapshot(devices, entities, currentStates, time.Now().UTC())
			c.store.ReplaceSource("zha", homeAssistantDevices, connections)
		}
		return nil
	}

	for _, message := range pending {
		if err := handleMessage(message); err != nil {
			return err
		}
	}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-refreshTimer.C:
			return errRefresh
		case result := <-readResults:
			if result.err != nil {
				return result.err
			}
			if err := handleMessage(result.message); err != nil {
				return err
			}
		}
	}
}

type readResult struct {
	message json.RawMessage
	err     error
}

func readMessages(ctx context.Context, connection *websocket.Conn, results chan<- readResult) {
	for {
		_, message, err := connection.ReadMessage()
		result := readResult{message: message, err: err}
		select {
		case results <- result:
		case <-ctx.Done():
			return
		}
		if err != nil {
			return
		}
	}
}

func sendCommand(connection *websocket.Conn, id int, command map[string]any, result any) ([]json.RawMessage, error) {
	command["id"] = id
	_ = connection.SetWriteDeadline(time.Now().Add(10 * time.Second))
	if err := connection.WriteJSON(command); err != nil {
		return nil, fmt.Errorf("send Home Assistant command: %w", err)
	}
	pending := make([]json.RawMessage, 0)
	for {
		_ = connection.SetReadDeadline(time.Now().Add(30 * time.Second))
		_, raw, err := connection.ReadMessage()
		if err != nil {
			return nil, fmt.Errorf("read Home Assistant command response: %w", err)
		}
		var response wsEnvelope
		if err := json.Unmarshal(raw, &response); err != nil {
			return nil, fmt.Errorf("decode Home Assistant command response: %w", err)
		}
		if response.Type == "event" {
			pending = append(pending, append(json.RawMessage(nil), raw...))
			continue
		}
		if response.ID != id {
			continue
		}
		if response.Type != "result" || !response.Success {
			if response.Error != nil {
				return nil, fmt.Errorf("Home Assistant command failed (%s): %s", response.Error.Code, response.Error.Message)
			}
			return nil, fmt.Errorf("Home Assistant command %d failed", id)
		}
		if result != nil && len(response.Result) > 0 {
			if err := json.Unmarshal(response.Result, result); err != nil {
				return nil, fmt.Errorf("decode Home Assistant command result: %w", err)
			}
		}
		return pending, nil
	}
}

func websocketURL(baseURL string) (string, error) {
	parsed, err := url.Parse(baseURL)
	if err != nil {
		return "", fmt.Errorf("invalid HA_URL: %w", err)
	}
	switch parsed.Scheme {
	case "http":
		parsed.Scheme = "ws"
	case "https":
		parsed.Scheme = "wss"
	case "ws", "wss":
	default:
		return "", fmt.Errorf("HA_URL must use http, https, ws, or wss")
	}
	parsed.Path = strings.TrimRight(parsed.Path, "/") + "/api/websocket"
	return parsed.String(), nil
}

func buildSnapshot(
	registryDevices []registryDevice,
	registryEntities []registryEntity,
	states map[string]entityState,
	now time.Time,
) ([]model.Device, []model.Connection, map[string]string) {
	zhaDevices := make(map[string]registryDevice)
	publicIDs := make(map[string]string)
	addresses := make(map[string]string)
	for _, device := range registryDevices {
		address := zhaAddress(device)
		if address == "" {
			continue
		}
		zhaDevices[device.ID] = device
		publicIDs[device.ID] = "zha:" + device.ID
		addresses[device.ID] = address
	}

	entitiesByDevice := make(map[string][]registryEntity)
	entityOwners := make(map[string]string)
	for _, entity := range registryEntities {
		if _, ok := zhaDevices[entity.DeviceID]; !ok || entity.EntityID == "" {
			continue
		}
		if entity.DisabledBy != nil && *entity.DisabledBy != "" {
			continue
		}
		entitiesByDevice[entity.DeviceID] = append(entitiesByDevice[entity.DeviceID], entity)
		entityOwners[entity.EntityID] = entity.DeviceID
	}

	summaries := make(map[string]deviceSummary, len(zhaDevices))
	devices := make([]model.Device, 0, len(zhaDevices))
	for registryID, entry := range zhaDevices {
		attachedEntities := entitiesByDevice[registryID]
		summary := summarizeDevice(attachedEntities, states)
		summaries[registryID] = summary
		metadata := make(map[string]string)
		addMetadata(metadata, "manufacturer", entry.Manufacturer)
		addMetadata(metadata, "model", entry.Model)
		addMetadata(metadata, "sw_version", entry.SWVersion)
		addMetadata(metadata, "hw_version", entry.HWVersion)
		addMetadata(metadata, "via_device_id", entry.ViaDeviceID)
		name := firstNonEmpty(entry.NameByUser, entry.Name, entry.Model, addresses[registryID])
		devices = append(devices, model.Device{
			ID: publicIDs[registryID], Source: "zha", Name: name, Kind: "zigbee_device",
			Status: summary.status, Address: addresses[registryID], UpdatedAt: now,
			Metadata: metadata, Entities: summary.entities,
		})
	}

	connections := make([]model.Connection, 0)
	for registryID, entry := range zhaDevices {
		parentID, exists := publicIDs[entry.ViaDeviceID]
		if !exists || parentID == publicIDs[registryID] {
			continue
		}
		child, parent := summaries[registryID], summaries[entry.ViaDeviceID]
		status := child.status
		if parent.status == model.StatusDisconnected || child.status == model.StatusDisconnected {
			status = model.StatusDisconnected
		} else if parent.status == model.StatusUnknown || child.status == model.StatusUnknown {
			status = model.StatusUnknown
		} else if parent.status == model.StatusWeak || child.status == model.StatusWeak {
			status = model.StatusWeak
		}
		connections = append(connections, model.Connection{
			ID: publicIDs[registryID] + "->" + parentID, Source: "zha", Type: "device_association",
			From: publicIDs[registryID], To: parentID, Status: status,
			LinkQuality: child.linkQuality, SignalDBM: child.signalDBM, UpdatedAt: now,
		})
	}
	return devices, connections, entityOwners
}

type deviceSummary struct {
	status      model.Status
	entities    []model.EntityState
	linkQuality *int
	signalDBM   *int
}

func summarizeDevice(entities []registryEntity, states map[string]entityState) deviceSummary {
	summary := deviceSummary{status: model.StatusUnknown}
	if len(entities) == 0 {
		return summary
	}
	sortEntities(entities)
	available, unavailable := false, 0
	summary.entities = make([]model.EntityState, 0, len(entities))
	for _, registryEntity := range entities {
		state, exists := states[registryEntity.EntityID]
		if exists && state.State == "unavailable" {
			unavailable++
		} else if exists && state.State != "" && state.State != "unknown" {
			available = true
		}
		summary.readMetrics(registryEntity.EntityID, state)
		entity := model.EntityState{
			EntityID: registryEntity.EntityID, State: state.State, Attributes: state.Attributes,
		}
		if changed, err := time.Parse(time.RFC3339Nano, state.LastChanged); err == nil {
			entity.LastChanged = &changed
		}
		summary.entities = append(summary.entities, entity)
	}
	if available {
		summary.status = model.StatusOnline
		if (summary.linkQuality != nil && *summary.linkQuality > 0 && *summary.linkQuality < 50) ||
			(summary.signalDBM != nil && *summary.signalDBM <= -75) {
			summary.status = model.StatusWeak
		}
	} else if unavailable == len(entities) {
		summary.status = model.StatusDisconnected
	}
	return summary
}

func (summary *deviceSummary) readMetrics(entityID string, state entityState) {
	name := strings.ToLower(entityID)
	for key, raw := range state.Attributes {
		switch strings.ToLower(key) {
		case "linkquality", "link_quality", "lqi":
			if value, ok := numeric(raw); ok && value > 0 {
				summary.linkQuality = intPointer(value)
			}
		case "rssi", "signal_strength":
			if value, ok := numeric(raw); ok {
				summary.signalDBM = intPointer(value)
			}
		}
	}
	if value, ok := numeric(state.State); ok {
		switch {
		case strings.Contains(name, "linkquality"), strings.Contains(name, "link_quality"), strings.HasSuffix(name, "_lqi"):
			if value > 0 {
				summary.linkQuality = intPointer(value)
			}
		case strings.Contains(name, "rssi"):
			summary.signalDBM = intPointer(value)
		}
	}
}

func zhaAddress(device registryDevice) string {
	for _, identifier := range device.Identifiers {
		if len(identifier) > 1 && strings.EqualFold(identifier[0], "zha") {
			return identifier[1]
		}
	}
	for _, connection := range device.Connections {
		if len(connection) > 1 && strings.EqualFold(connection[0], "mac") {
			return connection[1]
		}
	}
	return ""
}

func addMetadata(metadata map[string]string, key, value string) {
	if value != "" {
		metadata[key] = value
	}
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return value
		}
	}
	return "Unknown Zigbee device"
}

func numeric(value any) (int, bool) {
	switch typed := value.(type) {
	case float64:
		return int(typed), true
	case int:
		return typed, true
	case string:
		parsed, err := strconv.ParseFloat(typed, 64)
		if err == nil {
			return int(parsed), true
		}
	}
	return 0, false
}

func intPointer(value int) *int {
	return &value
}

func sortEntities(entities []registryEntity) {
	sort.Slice(entities, func(i, j int) bool {
		return entities[i].EntityID < entities[j].EntityID
	})
}

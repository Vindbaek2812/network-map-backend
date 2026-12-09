package unifi

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"network-map-backend/internal/model"
	"network-map-backend/internal/store"
)

type Client struct {
	baseURL     string
	username    string
	password    string
	site        string
	store       *store.Store
	logger      *log.Logger
	http        *http.Client
	mu          sync.Mutex
	known       map[string]model.Device
	links       map[string]model.Connection
	insecureTLS bool
}

func New(baseURL, username, password, site string, data *store.Store, logger *log.Logger) *Client {
	return NewWithTLS(baseURL, username, password, site, data, logger, false)
}

func NewWithTLS(baseURL, username, password, site string, data *store.Store, logger *log.Logger, insecureTLS bool) *Client {
	jar, _ := cookiejar.New(nil)
	transport := http.DefaultTransport.(*http.Transport).Clone()
	if insecureTLS {
		transport.TLSClientConfig = &tls.Config{InsecureSkipVerify: true} // Explicit opt-in for trusted LAN controllers with self-signed certificates.
	}
	return &Client{
		baseURL: strings.TrimRight(baseURL, "/"), username: username, password: password,
		site: site, store: data, logger: logger,
		http:        &http.Client{Timeout: 15 * time.Second, Jar: jar, Transport: transport},
		known:       make(map[string]model.Device),
		links:       make(map[string]model.Connection),
		insecureTLS: insecureTLS,
	}
}

func (c *Client) Run(ctx context.Context, interval time.Duration) {
	if c.baseURL == "" || c.username == "" || c.password == "" {
		c.logger.Printf("UniFi integration disabled: UNIFI_URL, UNIFI_USERNAME, and UNIFI_PASSWORD are required")
		return
	}
	if c.insecureTLS {
		c.logger.Printf("WARNING: UniFi TLS certificate verification is disabled")
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if err := c.poll(ctx); err != nil {
			c.logger.Printf("UniFi poll failed: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (c *Client) poll(ctx context.Context) error {
	clients, err := c.getList(ctx, "/proxy/network/api/s/"+url.PathEscape(c.site)+"/stat/sta")
	if err != nil {
		return fmt.Errorf("read clients: %w", err)
	}
	networkDevices, err := c.getList(ctx, "/proxy/network/api/s/"+url.PathEscape(c.site)+"/stat/device")
	if err != nil {
		return fmt.Errorf("read network devices: %w", err)
	}

	now := time.Now().UTC()
	devices := make([]model.Device, 0, len(c.known)+len(networkDevices))
	connections := make([]model.Connection, 0, len(clients))
	current := make(map[string]model.Device, len(clients))

	for _, entry := range networkDevices {
		mac := normalizeMAC(text(entry["mac"]))
		if mac == "" {
			continue
		}
		name := firstNonEmpty(text(entry["name"]), text(entry["hostname"]), text(entry["model"]), mac)
		kind := "network_device"
		if strings.Contains(strings.ToLower(text(entry["type"])), "ap") || strings.Contains(strings.ToLower(text(entry["model"])), "u6") || strings.Contains(strings.ToLower(text(entry["model"])), "u7") {
			kind = "access_point"
		} else if strings.Contains(strings.ToLower(text(entry["type"])), "switch") {
			kind = "switch"
		}
		status := parseDeviceStatus(entry["state"])
		current["unifi:"+mac] = model.Device{
			ID: "unifi:" + mac, Source: "unifi", Name: name, Kind: kind, Status: status,
			Address: text(entry["ip"]), UpdatedAt: now,
			Metadata: map[string]string{"mac": mac, "model": text(entry["model"])},
		}
	}

	seenClients := make(map[string]bool, len(clients))
	for _, entry := range clients {
		mac := normalizeMAC(text(entry["mac"]))
		if mac == "" {
			continue
		}
		id := "unifi:" + mac
		seenClients[id] = true
		name := firstNonEmpty(text(entry["name"]), text(entry["hostname"]), text(entry["oui"]), mac)
		signal := integer(entry["signal"])
		if signal == 0 {
			signal = integer(entry["rssi"])
		}
		status := model.StatusOnline
		if !boolean(entry["is_wired"]) && signal != 0 && signal <= -75 {
			status = model.StatusWeak
		}
		client := model.Device{
			ID: id, Source: "unifi", Name: name, Kind: "client", Status: status,
			Address: text(entry["ip"]), UpdatedAt: now,
			Metadata: map[string]string{"mac": mac, "hostname": text(entry["hostname"]), "ssid": text(entry["essid"])},
		}
		current[id] = client

		parent := normalizeMAC(text(entry["ap_mac"]))
		if parent == "" {
			parent = normalizeMAC(text(entry["sw_mac"]))
		}
		if parent != "" {
			parentID := "unifi:" + parent
			if _, exists := current[parentID]; !exists {
				current[parentID] = model.Device{
					ID: parentID, Source: "unifi", Name: "Network device " + parent,
					Kind: "network_device", Status: model.StatusUnknown, UpdatedAt: now,
					Metadata: map[string]string{"mac": parent},
				}
			}
			var signalPointer *int
			if signal != 0 {
				value := signal
				signalPointer = &value
			}
			connection := model.Connection{
				ID: id + "->" + parentID, Source: "unifi", Type: "network_link", From: id, To: parentID,
				Status: status, SignalDBM: signalPointer, UpdatedAt: now,
			}
			connections = append(connections, connection)
		}
	}

	c.mu.Lock()
	for id, previous := range c.known {
		if previous.Kind == "client" && !seenClients[id] {
			previous.Status = model.StatusDisconnected
			previous.UpdatedAt = now
			current[id] = previous
		} else if previous.Kind != "client" {
			if _, exists := current[id]; !exists {
				previous.Status = model.StatusDisconnected
				previous.UpdatedAt = now
				current[id] = previous
			}
		}
	}
	for id, device := range current {
		c.known[id] = device
	}
	for _, connection := range connections {
		c.links[connection.ID] = connection
	}
	activeLinks := make(map[string]bool, len(connections))
	for _, connection := range connections {
		activeLinks[connection.ID] = true
	}
	connections = connections[:0]
	for id, connection := range c.links {
		if !activeLinks[id] {
			connection.Status = model.StatusDisconnected
			connection.UpdatedAt = now
			c.links[id] = connection
		}
		connections = append(connections, connection)
	}
	for _, device := range c.known {
		devices = append(devices, device)
	}
	c.mu.Unlock()

	c.store.ReplaceSource("unifi", devices, connections)
	return nil
}

func (c *Client) getList(ctx context.Context, path string) ([]map[string]any, error) {
	data, status, err := c.request(ctx, http.MethodGet, path, nil)
	if err != nil {
		return nil, err
	}
	if status == http.StatusUnauthorized || status == http.StatusForbidden {
		if err := c.login(ctx); err != nil {
			return nil, err
		}
		data, status, err = c.request(ctx, http.MethodGet, path, nil)
		if err != nil {
			return nil, err
		}
	}
	if status < 200 || status >= 300 {
		return nil, fmt.Errorf("controller returned HTTP %d for %s", status, path)
	}
	var response struct {
		Data []map[string]any `json:"data"`
	}
	if err := json.Unmarshal(data, &response); err == nil && response.Data != nil {
		return response.Data, nil
	}
	var direct []map[string]any
	if err := json.Unmarshal(data, &direct); err != nil {
		return nil, fmt.Errorf("decode response from %s: %w", path, err)
	}
	return direct, nil
}

func (c *Client) login(ctx context.Context) error {
	payload, err := json.Marshal(map[string]any{"username": c.username, "password": c.password, "remember": true})
	if err != nil {
		return err
	}
	_, status, err := c.request(ctx, http.MethodPost, "/api/auth/login", payload)
	if err != nil {
		return err
	}
	if status >= 200 && status < 300 {
		return nil
	}
	return fmt.Errorf("controller login returned HTTP %d", status)
}

func (c *Client) request(ctx context.Context, method, path string, body []byte) ([]byte, int, error) {
	request, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, bytes.NewReader(body))
	if err != nil {
		return nil, 0, err
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := c.http.Do(request)
	if err != nil {
		return nil, 0, err
	}
	defer response.Body.Close()
	var data bytes.Buffer
	if _, err := data.ReadFrom(response.Body); err != nil {
		return nil, response.StatusCode, err
	}
	return data.Bytes(), response.StatusCode, nil
}

func normalizeMAC(value string) string {
	return strings.ToLower(strings.ReplaceAll(strings.ReplaceAll(strings.TrimSpace(value), ":", ""), "-", ""))
}

func text(value any) string {
	if value == nil {
		return ""
	}
	return fmt.Sprint(value)
}

func number(value any) int {
	return integer(value)
}

func parseDeviceStatus(value any) model.Status {
	switch typed := value.(type) {
	case bool:
		if typed {
			return model.StatusOnline
		}
		return model.StatusDisconnected
	case string:
		switch strings.ToLower(strings.TrimSpace(typed)) {
		case "connected", "online", "active":
			return model.StatusOnline
		case "disconnected", "offline", "inactive":
			return model.StatusDisconnected
		}
		numeric, err := strconv.Atoi(strings.TrimSpace(typed))
		if err == nil {
			return parseDeviceStatus(numeric)
		}
	case float64:
		if typed == 1 {
			return model.StatusOnline
		}
		if typed == 0 {
			return model.StatusDisconnected
		}
	case int:
		if typed == 1 {
			return model.StatusOnline
		}
		if typed == 0 {
			return model.StatusDisconnected
		}
	}
	return model.StatusUnknown
}

func integer(value any) int {
	switch typed := value.(type) {
	case float64:
		return int(typed)
	case int:
		return typed
	case string:
		parsed, _ := strconv.Atoi(typed)
		return parsed
	default:
		return 0
	}
}

func boolean(value any) bool {
	switch typed := value.(type) {
	case bool:
		return typed
	case string:
		return typed == "true" || typed == "1"
	case float64:
		return typed != 0
	default:
		return false
	}
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return value
		}
	}
	return "Unknown device"
}

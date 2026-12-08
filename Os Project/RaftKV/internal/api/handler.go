package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"time"

	"raftkv/internal/raft"
	"raftkv/internal/storage"
)

const maxRequestBody = 1 << 20

type Store interface {
	Put(key, value string) error
	Get(key string) (string, error)
	Delete(key string) error
	Scan() (map[string]string, error)
}

type Handler struct {
	node          *raft.Node
	store         Store
	nodeAddresses map[string]string
	client        *http.Client
}

type putRequest struct {
	Value *string `json:"value"`
}

type response struct {
	Status  string            `json:"status"`
	Key     string            `json:"key,omitempty"`
	Value   string            `json:"value"`
	Records map[string]string `json:"records"`
	Error   string            `json:"error,omitempty"`
}

func NewHandler(node *raft.Node, store Store, nodeAddresses map[string]string) (*Handler, error) {
	if node == nil {
		return nil, errors.New("Raft node cannot be nil")
	}
	if store == nil {
		return nil, errors.New("storage engine cannot be nil")
	}
	addresses := make(map[string]string, len(nodeAddresses))
	for id, address := range nodeAddresses {
		if id == "" || address == "" {
			return nil, errors.New("node IDs and HTTP addresses cannot be empty")
		}
		if !strings.HasPrefix(address, "http://") && !strings.HasPrefix(address, "https://") {
			address = "http://" + address
		}
		addresses[id] = strings.TrimRight(address, "/")
	}

	return &Handler{
		node:          node,
		store:         store,
		nodeAddresses: addresses,
		client:        &http.Client{Timeout: 5 * time.Second},
	}, nil
}

func (h *Handler) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/kv/", h.handleKV)
	mux.HandleFunc("/scan", h.handleScan)
	mux.HandleFunc("/status", h.handleStatus)
	return mux
}

func (h *Handler) handleKV(w http.ResponseWriter, r *http.Request) {
	forwarded, err := h.forwardIfFollower(w, r)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	if forwarded {
		return
	}

	key := strings.TrimPrefix(r.URL.Path, "/kv/")
	if key == "" || strings.Contains(key, "/") {
		writeError(w, http.StatusBadRequest, "exactly one non-empty key path segment is required")
		return
	}

	switch r.Method {
	case http.MethodPut:
		var payload putRequest
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxRequestBody))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&payload); err != nil {
			status := http.StatusBadRequest
			var maxBytesError *http.MaxBytesError
			if errors.As(err, &maxBytesError) {
				status = http.StatusRequestEntityTooLarge
			}
			writeError(w, status, "request body must be JSON with a string value")
			return
		}
		if payload.Value == nil {
			writeError(w, http.StatusBadRequest, "value is required")
			return
		}
		if err := ensureJSONEOF(decoder); err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		if _, err := h.node.Propose(raft.CommandPut, key, *payload.Value); err != nil {
			writeError(w, http.StatusServiceUnavailable, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, response{Status: "success", Key: key, Value: *payload.Value})
	case http.MethodGet:
		if _, err := h.readBarrier(r); err != nil {
			writeError(w, http.StatusServiceUnavailable, err.Error())
			return
		}
		value, err := h.store.Get(key)
		if errors.Is(err, storage.ErrKeyNotFound) {
			writeError(w, http.StatusNotFound, err.Error())
			return
		}
		if err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, response{Status: "success", Key: key, Value: value})
	case http.MethodDelete:
		if _, err := h.node.Propose(raft.CommandDelete, key, ""); err != nil {
			writeError(w, http.StatusServiceUnavailable, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, response{Status: "success", Key: key})
	default:
		w.Header().Set("Allow", "GET, PUT, DELETE")
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

func (h *Handler) handleScan(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", "GET")
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	forwarded, err := h.forwardIfFollower(w, r)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	if forwarded {
		return
	}
	if _, err := h.readBarrier(r); err != nil {
		writeError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	records, err := h.store.Scan()
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, response{Status: "success", Records: records})
}

func (h *Handler) handleStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", "GET")
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	snapshot := h.node.Snapshot()
	writeJSON(w, http.StatusOK, struct {
		Status      string `json:"status"`
		ID          string `json:"id"`
		State       string `json:"state"`
		Term        int    `json:"term"`
		LeaderID    string `json:"leader_id,omitempty"`
		CommitIndex int    `json:"commit_index"`
		LastApplied int    `json:"last_applied"`
	}{
		Status:      "success",
		ID:          snapshot.ID,
		State:       stateName(snapshot.State),
		Term:        snapshot.CurrentTerm,
		LeaderID:    snapshot.LeaderID,
		CommitIndex: snapshot.CommitIndex,
		LastApplied: snapshot.LastApplied,
	})
}

func (h *Handler) readBarrier(r *http.Request) (int, error) {
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	return h.node.ReadBarrier(ctx)
}

func (h *Handler) forwardIfFollower(w http.ResponseWriter, r *http.Request) (bool, error) {
	snapshot := h.node.Snapshot()
	if snapshot.State == raft.Leader && snapshot.LeaderID == snapshot.ID {
		return false, nil
	}
	if snapshot.LeaderID == "" || snapshot.LeaderID == snapshot.ID {
		return false, errors.New("no current leader is available")
	}
	address, ok := h.nodeAddresses[snapshot.LeaderID]
	if !ok {
		return false, fmt.Errorf("HTTP address for leader %q is not configured", snapshot.LeaderID)
	}
	request, err := http.NewRequestWithContext(
		r.Context(),
		r.Method,
		address+r.URL.RequestURI(),
		r.Body,
	)
	if err != nil {
		return false, fmt.Errorf("create leader request: %w", err)
	}
	request.ContentLength = r.ContentLength
	request.Header = r.Header.Clone()

	reply, err := h.client.Do(request)
	if err != nil {
		return false, fmt.Errorf("forward request to leader: %w", err)
	}
	defer reply.Body.Close()
	for name, values := range reply.Header {
		for _, value := range values {
			w.Header().Add(name, value)
		}
	}
	w.WriteHeader(reply.StatusCode)
	if _, err := io.Copy(w, reply.Body); err != nil {
		log.Printf("copy response from leader %q: %v", snapshot.LeaderID, err)
	}
	return true, nil
}

func ensureJSONEOF(decoder *json.Decoder) error {
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			return errors.New("request body must contain only one JSON value")
		}
		return fmt.Errorf("invalid trailing JSON: %w", err)
	}
	return nil
}

func stateName(state raft.State) string {
	switch state {
	case raft.Follower:
		return "follower"
	case raft.Candidate:
		return "candidate"
	case raft.Leader:
		return "leader"
	default:
		return "unknown"
	}
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, response{Status: "error", Error: message})
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(payload); err != nil {
		log.Printf("encode HTTP response: %v", err)
	}
}

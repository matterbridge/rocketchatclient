package rocketchatclient

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"
)

type recordingHandler struct {
	mu      sync.Mutex
	msgs    []*Message
	edits   []*Message
	members []*MemberEvent
}

func (h *recordingHandler) Ready() {}

func (h *recordingHandler) OnMessage(msg *Message) {
	h.mu.Lock()
	h.msgs = append(h.msgs, msg)
	h.mu.Unlock()
}

func (h *recordingHandler) OnEdit(msg *Message) {
	h.mu.Lock()
	h.edits = append(h.edits, msg)
	h.mu.Unlock()
}

func (h *recordingHandler) OnDelete(_, _ string) {}

func (h *recordingHandler) OnReaction(_ *ReactionEvent) {}

func (h *recordingHandler) OnRoomChange(_ *Room) {}

func (h *recordingHandler) OnPresence(_, _ string) {}

func (h *recordingHandler) OnMember(ev *MemberEvent) {
	h.mu.Lock()
	h.members = append(h.members, ev)
	h.mu.Unlock()
}

func newMyMessagesTestClient(t *testing.T, h Handler) *Client {
	t.Helper()

	cache, err := newStateCache(64, 64, 64)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)

	rootLogger, rootAPILogger := newLoggers()

	return &Client{
		handler:         h,
		ctx:             ctx,
		cancel:          cancel,
		userID:          "uMe",
		rootLogger:      rootLogger,
		logger:          rootLogger.WithField("prefix", "rocketchatclient"),
		rootAPILogger:   rootAPILogger,
		apiLogger:       rootAPILogger.WithField("prefix", "rocketchatclient: API"),
		cache:           cache,
		roomDeleteSubs:  make(map[string]string),
		roomTypingSubs:  make(map[string]string),
		roomSubInFlight: make(map[string]struct{}),
	}
}

func mustMarshalRaw(t *testing.T, v any) json.RawMessage {
	t.Helper()

	data, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}

	return data
}

func TestHandleStreamRoomMessageFiltersUnjoinedRooms(t *testing.T) {
	h := &recordingHandler{}
	c := newMyMessagesTestClient(t, h)

	const (
		joinedRoomID    = "JOINED12345678901"
		unjoinedRoomID  = "UNJOIN12345678901"
		racedRoomID     = "RACED123456789012"
		explicitRoomID  = "EXPLIC12345678901"
		editedTimestamp = "2026-12-25T06:13:01Z"
	)

	c.cache.upsertSubscription(&Subscription{
		RoomID: joinedRoomID,
		Name:   "general",
		Type:   RoomTypeChannel,
		Open:   true,
	})

	// 1. Explicit roomParticipant: false on __my_messages__ must drop messages, edits, and system messages.
	c.handleStreamRoomMessage(t.Context(), &ddpFields{
		EventName: myMessagesEvent,
		Args: []json.RawMessage{
			mustMarshalRaw(t, map[string]any{
				"_id": "unjoinedMsg123456",
				"rid": unjoinedRoomID,
				"msg": "public channel chatter",
				"u":   map[string]any{"_id": "uBob", "username": "bob"},
			}),
			mustMarshalRaw(t, map[string]any{
				"roomType":        "c",
				"roomParticipant": false,
				"roomName":        "Open-Source-AI-club",
			}),
		},
	}, true)

	c.handleStreamRoomMessage(t.Context(), &ddpFields{
		EventName: myMessagesEvent,
		Args: []json.RawMessage{
			mustMarshalRaw(t, map[string]any{
				"_id":      "unjoinedEdit12345",
				"rid":      unjoinedRoomID,
				"msg":      "edited public chatter",
				"editedAt": editedTimestamp,
				"u":        map[string]any{"_id": "uBob", "username": "bob"},
			}),
			mustMarshalRaw(t, map[string]any{
				"roomType":        "c",
				"roomParticipant": false,
			}),
		},
	}, true)

	c.handleStreamRoomMessage(t.Context(), &ddpFields{
		EventName: myMessagesEvent,
		Args: []json.RawMessage{
			mustMarshalRaw(t, map[string]any{
				"_id": "unjoinedJoin12345",
				"rid": unjoinedRoomID,
				"t":   "uj",
				"u":   map[string]any{"_id": "uBob", "username": "bob"},
			}),
			mustMarshalRaw(t, map[string]any{
				"roomType":        "c",
				"roomParticipant": false,
			}),
		},
	}, true)

	// 2. Missing args[1] (or omitted roomParticipant) on __my_messages__ must drop unsubscribed rooms.
	c.handleStreamRoomMessage(t.Context(), &ddpFields{
		EventName: myMessagesEvent,
		Args: []json.RawMessage{
			mustMarshalRaw(t, map[string]any{
				"_id": "unjoinedNoMeta123",
				"rid": unjoinedRoomID,
				"msg": "unsubscribed without metadata",
				"u":   map[string]any{"_id": "uBob", "username": "bob"},
			}),
		},
	}, true)

	c.handleStreamRoomMessage(t.Context(), &ddpFields{
		EventName: myMessagesEvent,
		Args: []json.RawMessage{
			mustMarshalRaw(t, map[string]any{
				"_id": "unjoinedPartial12",
				"rid": unjoinedRoomID,
				"msg": "unsubscribed without roomParticipant key",
				"u":   map[string]any{"_id": "uBob", "username": "bob"},
			}),
			mustMarshalRaw(t, map[string]any{
				"roomType": "c",
			}),
		},
	}, true)

	if _, cached := c.CachedMessage("unjoinedMsg123456"); cached {
		t.Fatal("unjoined message should not be cached")
	}

	if _, cached := c.CachedMessage("unjoinedNoMeta123"); cached {
		t.Fatal("unjoined message without metadata should not be cached")
	}

	if c.lastSync.Load() != 0 {
		t.Fatalf("dropped unjoined messages must not advance lastSync, got %d", c.lastSync.Load())
	}

	// 3. Subscribed room without args[1] must still be delivered.
	c.handleStreamRoomMessage(t.Context(), &ddpFields{
		EventName: myMessagesEvent,
		Args: []json.RawMessage{
			mustMarshalRaw(t, map[string]any{
				"_id": "joinedMsg12345678",
				"rid": joinedRoomID,
				"msg": "hello joined room",
				"u":   map[string]any{"_id": "uAlice", "username": "alice"},
			}),
		},
	}, true)

	// 4. Explicit roomParticipant: true must be delivered even before subscriptions-changed arrives.
	c.handleStreamRoomMessage(t.Context(), &ddpFields{
		EventName: myMessagesEvent,
		Args: []json.RawMessage{
			mustMarshalRaw(t, map[string]any{
				"_id": "racedRoomMsg12345",
				"rid": racedRoomID,
				"msg": "new DM arrived before subscriptions-changed",
				"u":   map[string]any{"_id": "uAlice", "username": "alice"},
			}),
			mustMarshalRaw(t, map[string]any{
				"roomType":        "d",
				"roomParticipant": true,
			}),
		},
	}, true)

	// 5. Explicit per-room stream-room-messages eventName bypasses __my_messages__ filtering.
	c.handleStreamRoomMessage(t.Context(), &ddpFields{
		EventName: explicitRoomID,
		Args: []json.RawMessage{
			mustMarshalRaw(t, map[string]any{
				"_id": "explicitRoomMsg12",
				"rid": explicitRoomID,
				"msg": "explicit room stream message",
				"u":   map[string]any{"_id": "uAlice", "username": "alice"},
			}),
		},
	}, true)

	h.mu.Lock()
	defer h.mu.Unlock()

	if len(h.edits) != 0 {
		t.Fatalf("expected 0 edits, got %d", len(h.edits))
	}

	if len(h.members) != 0 {
		t.Fatalf("expected 0 member events from unjoined room, got %d", len(h.members))
	}

	gotIDs := make([]string, 0, len(h.msgs))
	for _, m := range h.msgs {
		gotIDs = append(gotIDs, m.ID)
	}

	wantIDs := []string{"joinedMsg12345678", "racedRoomMsg12345", "explicitRoomMsg12"}
	if !slices.Equal(gotIDs, wantIDs) {
		t.Fatalf("delivered messages = %v, want %v", gotIDs, wantIDs)
	}
}

func TestHandleStreamRoomMessageDoesNotSubscribeUnjoinedRoom(t *testing.T) {
	h := &recordingHandler{}
	c := newMyMessagesTestClient(t, h)

	conn := newDDPConn(nil)
	c.setActiveConn(conn)
	t.Cleanup(conn.close)

	const unjoinedRoomID = "UNJOIN98765432101"

	c.handleStreamRoomMessage(t.Context(), &ddpFields{
		EventName: myMessagesEvent,
		Args: []json.RawMessage{
			mustMarshalRaw(t, map[string]any{
				"_id": "unjoinedSubCheck1",
				"rid": unjoinedRoomID,
				"msg": "should not trigger SubscribeRoom",
				"u":   map[string]any{"_id": "uBob", "username": "bob"},
			}),
			mustMarshalRaw(t, map[string]any{
				"roomType":        "c",
				"roomParticipant": false,
			}),
		},
	}, true)

	c.wg.Wait()

	select {
	case frame := <-conn.writeCh:
		t.Fatalf("expected no DDP subscribe frame for unjoined room, got %s", string(frame))
	default:
	}
}

func TestCreateDMSeedsSubscriptionCacheWithoutClobberingExisting(t *testing.T) {
	const (
		newDMID      = "NEWDM123456789012"
		existingDMID = "OLDDM123456789012"
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/im.create" {
			w.WriteHeader(http.StatusNotFound)

			return
		}

		var req struct {
			Username string `json:"username"`
		}

		_ = json.NewDecoder(r.Body).Decode(&req)

		roomID := newDMID
		if req.Username == "bob" {
			roomID = existingDMID
		}

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"success": true,
			"room": map[string]any{
				"_id":  roomID,
				"t":    "d",
				"name": req.Username,
				"uids": []string{"uMe", "uPeer"},
			},
		})
	}))
	t.Cleanup(srv.Close)

	c := newMyMessagesTestClient(t, &recordingHandler{})
	c.httpURL = srv.URL
	c.httpClient = srv.Client()
	c.authToken = "tok"

	seenAt := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	c.cache.upsertSubscription(&Subscription{
		RoomID:   existingDMID,
		Name:     "bob",
		Type:     RoomTypeDirect,
		Open:     true,
		LastSeen: Timestamp{Time: seenAt},
	})

	_, err := c.CreateDM(t.Context(), "alice")
	if err != nil {
		t.Fatal(err)
	}

	if !c.cache.hasSubscription(newDMID) {
		t.Fatal("CreateDM should seed subscription cache for newly created DM")
	}

	_, err = c.CreateDM(t.Context(), "bob")
	if err != nil {
		t.Fatal(err)
	}

	sub, ok := c.Subscription(existingDMID)
	if !ok {
		t.Fatal("existing DM subscription should remain cached")
	}

	if !sub.LastSeen.Time.Equal(seenAt) {
		t.Fatalf("existing DM LastSeen clobbered: got %v, want %v", sub.LastSeen.Time, seenAt)
	}
}

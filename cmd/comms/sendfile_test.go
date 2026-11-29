package main

import (
	"context"
	"encoding/json"
	"net/http"
	"path/filepath"
	"strings"
	"testing"

	"github.com/joaohts/comms/internal/client"
	"github.com/joaohts/comms/internal/comms"
)

func TestSendFileFollowsTheTransferToItsOutcome(t *testing.T) {
	var got comms.FileSendRequest
	polls := 0
	outcome := comms.FileTransfer{ID: "ft_1", State: "delivered", Stage: "message", PiecesSent: 3, PiecesTotal: 3}
	a, out := testApp(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case bindings(w, r):
		case r.Method == "POST" && r.URL.Path == "/v1/files":
			json.NewDecoder(r.Body).Decode(&got)
			json.NewEncoder(w).Encode(comms.FileTransfer{ID: "ft_1", State: "sending", Stage: "pieces", PiecesTotal: 3})
		case r.Method == "GET" && r.URL.Path == "/v1/files/ft_1":
			polls++
			json.NewEncoder(w).Encode(outcome)
		default:
			t.Errorf("unexpected route %s %s", r.Method, r.URL.Path)
		}
	}))
	if err := a.run(context.Background(), []string{"send-file", "--to", "pi:app", "--caption", "the log", "build.log"}); err != nil {
		t.Fatal(err)
	}
	if got.SessionID != "s_1" || got.To != "pi:app" || got.Caption != "the log" || !filepath.IsAbs(got.Path) || filepath.Base(got.Path) != "build.log" {
		t.Fatalf("wrong request: %+v", got)
	}
	if polls != 1 || strings.TrimSpace(out.String()) != "ft_1 delivered" {
		t.Fatalf("polls=%d output=%q", polls, out.String())
	}
	out.Reset()
	outcome = comms.FileTransfer{ID: "ft_1", State: "failed", Stage: "pieces", Failure: "hash_mismatch"}
	err := a.run(context.Background(), []string{"send-file", "--to", "pi:app", "build.log"})
	var api *client.Error
	if err == nil || !errorsAs(err, &api) || api.Code != "hash_mismatch" || strings.TrimSpace(out.String()) != "ft_1 failed hash_mismatch" {
		t.Fatalf("err=%v output=%q", err, out.String())
	}
	out.Reset()
	if err := a.run(context.Background(), []string{"file-status", "ft_1", "--compact"}); err != nil {
		t.Fatal(err)
	}
	var compact map[string]any
	if json.Unmarshal(out.Bytes(), &compact) != nil || compact["failure_code"] != "hash_mismatch" || compact["sha256"] != nil {
		t.Fatalf("compact status: %q", out.String())
	}
	if err := a.run(context.Background(), []string{"send-file", "build.log"}); err == nil {
		t.Fatal("a missing --to must be refused")
	}
}

func errorsAs(err error, target **client.Error) bool {
	e, ok := err.(*client.Error)
	if ok {
		*target = e
	}
	return ok
}

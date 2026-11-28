package comms

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

func maintenanceInsert(t *testing.T, s *Store, id, senderMachine, senderAgent, recipientMachine, recipientAgent, state, failure string, expires int64) {
	t.Helper()
	m := Message{ID: id, SenderMachine: senderMachine, SenderAgent: senderAgent, RecipientMachine: recipientMachine, RecipientAgent: recipientAgent,
		Kind: "message", Wire: []byte(`{}`), State: "queued", CreatedAt: Now() - 1000, ExpiresAt: expires, Hash: id}
	if _, _, e := s.Insert(m, false); e != nil {
		t.Fatal(e)
	}
	if _, e := s.DB.Exec(`UPDATE messages SET state=?,failure_code=? WHERE sender_machine_id=? AND id=?`, state, failure, senderMachine, id); e != nil {
		t.Fatal(e)
	}
}

func maintenanceState(t *testing.T, s *Store, id string) (state, failure string) {
	t.Helper()
	e := s.DB.QueryRow(`SELECT state,failure_code FROM messages WHERE id=?`, id).Scan(&state, &failure)
	if e != nil {
		return "", ""
	}
	return state, failure
}

// Expired messages used to stay forever unless someone ran `comms prune`
// (the 74k-row pile-up of 2026-11). Maintenance now deletes them once their
// retention has passed, and leaves handed-off history alone.
func TestExpireDeletesOldExpiredMessagesButKeepsHistory(t *testing.T) {
	s := cryptoStoreFixture(t, nil)
	a := cryptoStoreOpen(t, s, "porter", "porter", false)
	me := s.Identity.MachineID
	old := Now() - ExpiredRetention.Milliseconds() - 1000
	recent := Now() - 1000
	maintenanceInsert(t, s, "msg_expired_old", me, a.Agent.ID, "m_phone", "a_app", "expired", "expired", old)
	maintenanceInsert(t, s, "msg_expired_recent", me, a.Agent.ID, "m_phone", "a_app", "expired", "expired", recent)
	maintenanceInsert(t, s, "msg_queued_old", me, a.Agent.ID, "m_phone", "a_app", "queued", "", old)
	maintenanceInsert(t, s, "msg_handed_old", me, a.Agent.ID, "m_phone", "a_app", "handed_off", "", old)
	maintenanceInsert(t, s, "msg_undeliverable_old", me, a.Agent.ID, "m_phone", "a_app", "undeliverable", "agent_ended", old)
	// An inbound message whose expiry receipt is still owed must survive.
	maintenanceInsert(t, s, "msg_owes_receipt", "m_phone", "a_app", me, a.Agent.ID, "expired", "expired", old)
	if _, e := s.DB.Exec(`UPDATE messages SET receipt_pending=1 WHERE id='msg_owes_receipt'`); e != nil {
		t.Fatal(e)
	}
	if e := s.Expire(); e != nil {
		t.Fatal(e)
	}
	for id, want := range map[string]string{
		"msg_expired_old":       "",
		"msg_queued_old":        "", // expired and past retention in the same sweep
		"msg_expired_recent":    "expired",
		"msg_handed_old":        "handed_off",
		"msg_undeliverable_old": "undeliverable",
		"msg_owes_receipt":      "expired",
	} {
		if got, _ := maintenanceState(t, s, id); got != want {
			t.Errorf("%s: state %q, want %q (empty = deleted)", id, got, want)
		}
	}
}

// An uncertain handoff never expired and counted against the agent's pending
// limit forever. It now expires with its lifetime, keeps its failure code and
// frees the quota.
func TestExpireEndsUncertainMessagesAndFreesQuota(t *testing.T) {
	s := cryptoStoreFixture(t, func(c *Config) { c.LocalCount = 1 })
	a := cryptoStoreOpen(t, s, "porter", "porter", false)
	me := s.Identity.MachineID
	maintenanceInsert(t, s, "msg_uncertain", me, a.Agent.ID, "m_work", "a_porter", "uncertain", "node_restarted_during_handoff", Now()-1000)
	next := Message{ID: "msg_next", SenderMachine: me, SenderAgent: a.Agent.ID, RecipientMachine: "m_work", RecipientAgent: "a_porter",
		Kind: "message", Wire: []byte(`{}`), State: "queued", CreatedAt: Now(), ExpiresAt: time.Now().Add(time.Hour).UnixMilli(), Hash: "msg_next"}
	if _, _, e := s.Insert(next, false); e == nil {
		t.Fatal("uncertain message should hold the only pending slot before expiry")
	}
	if e := s.Expire(); e != nil {
		t.Fatal(e)
	}
	if state, failure := maintenanceState(t, s, "msg_uncertain"); state != "expired" || failure != "node_restarted_during_handoff" {
		t.Fatalf("uncertain message after expiry: state %q failure %q", state, failure)
	}
	if _, _, e := s.Insert(next, false); e != nil {
		t.Fatalf("expired uncertain message still holds the pending slot: %v", e)
	}
	// A live uncertain message is left for the operator to resolve.
	maintenanceInsert(t, s, "msg_uncertain_live", "m_work", "a_porter", me, "a_other", "uncertain", "receiver_disconnected_during_handoff", time.Now().Add(time.Hour).UnixMilli())
	if e := s.Expire(); e != nil {
		t.Fatal(e)
	}
	if state, _ := maintenanceState(t, s, "msg_uncertain_live"); state != "uncertain" {
		t.Fatalf("live uncertain message changed to %q", state)
	}
}

func maintenancePlan(t *testing.T, s *Store, query string, args ...any) string {
	t.Helper()
	r, e := s.DB.Query(`EXPLAIN QUERY PLAN `+query, args...)
	if e != nil {
		t.Fatal(e)
	}
	defer r.Close()
	var plan []string
	for r.Next() {
		var id, parent, unused int
		var detail string
		if e = r.Scan(&id, &parent, &unused, &detail); e != nil {
			t.Fatal(e)
		}
		plan = append(plan, detail)
	}
	return strings.Join(plan, "\n")
}

// The every-second outgoing query and the expiry sweep must read only live
// rows, however much delivered history the machine has sent.
func TestPendingQueriesUsePartialIndexes(t *testing.T) {
	s := cryptoStoreFixture(t, nil)
	a := cryptoStoreOpen(t, s, "porter", "porter", false)
	me := s.Identity.MachineID
	for i := 0; i < 200; i++ {
		maintenanceInsert(t, s, fmt.Sprintf("msg_done_%03d", i), me, a.Agent.ID, "m_phone", "a_app", "handed_off", "", time.Now().Add(time.Hour).UnixMilli())
	}
	maintenanceInsert(t, s, "msg_pending", me, a.Agent.ID, "m_phone", "a_app", "queued", "", time.Now().Add(time.Hour).UnixMilli())
	if _, e := s.DB.Exec(`ANALYZE`); e != nil {
		t.Fatal(e)
	}
	now := Now()
	plan := maintenancePlan(t, s, `SELECT `+msgCols+` FROM messages `+pendingOutgoingTail, me, me, now, now, now, now, 256)
	for _, line := range strings.Split(plan, "\n") {
		if strings.Contains(line, "messages") && !strings.Contains(line, "pending_outgoing") {
			t.Fatalf("outgoing query reads messages without the pending_outgoing index:\n%s", plan)
		}
	}
	if !strings.Contains(plan, "pending_outgoing") {
		t.Fatalf("outgoing query does not use pending_outgoing:\n%s", plan)
	}
	got, e := s.PendingOutgoing(256)
	if e != nil || len(got) != 1 || got[0].ID != "msg_pending" {
		t.Fatalf("pending outgoing = %v, %v", got, e)
	}
	plan = maintenancePlan(t, s, `SELECT `+msgCols+` FROM messages WHERE expires_at<=? AND state IN('queued','forwarded','received','uncertain')`, now)
	if !strings.Contains(plan, "live_expiry") {
		t.Fatalf("expiry sweep does not use live_expiry:\n%s", plan)
	}
}

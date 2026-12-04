package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/joaohts/comms/internal/comms"
	"github.com/joaohts/comms/internal/porter"
)

// promptTestClock shrinks the hook's watch to milliseconds and sets where the
// owner is: at the machine (idle below the threshold) with the given focus.
func promptTestClock(t *testing.T, focus *atomic.Int32) {
	t.Helper()
	oldTick, oldOver, oldMin, oldIdle, oldFocus, oldRunning := promptTick, promptBudgetOver, promptMinWindow, hidIdle, sessionFocus, bashToolRunning
	bashToolRunning = func(string, time.Time) bool { return false }
	promptTick, promptBudgetOver, promptMinWindow = 5*time.Millisecond, 300*time.Millisecond, 100*time.Millisecond
	hidIdle = func() (time.Duration, bool) { return time.Millisecond, true }
	sessionFocus = func(string) focusState { return focusState(focus.Load()) }
	t.Cleanup(func() {
		promptTick, promptBudgetOver, promptMinWindow, hidIdle, sessionFocus, bashToolRunning = oldTick, oldOver, oldMin, oldIdle, oldFocus, oldRunning
	})
}

func transcriptLine(t *testing.T, path string, v any) {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	f.Write(append(data, '\n'))
}

func toolUseLine(id, command string) map[string]any {
	return map[string]any{"type": "assistant", "message": map[string]any{"role": "assistant", "content": []any{
		map[string]any{"type": "tool_use", "id": id, "name": "Bash", "input": map[string]any{"command": command}},
	}}}
}

func toolResultLine(id string) map[string]any {
	return map[string]any{"type": "user", "message": map[string]any{"role": "user", "content": []any{
		map[string]any{"tool_use_id": id, "type": "tool_result", "content": "ok"},
	}}}
}

func lastAudit(t *testing.T, dataDir string) porter.AuditRecord {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(dataDir, "porter", "audit.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	var r porter.AuditRecord
	if err := json.Unmarshal([]byte(lines[len(lines)-1]), &r); err != nil {
		t.Fatal(err)
	}
	return r
}

func TestBashToolInListing(t *testing.T) {
	listing := strings.Join([]string{
		"    1     0 10-02:03:04 /sbin/launchd",
		"  100     1    03:00:00 /Users/x/.local/bin/claude --mcp-config {}",
		"  200   100       00:40 /bin/zsh -c source /Users/x/.claude/shell-snapshots/snapshot-zsh-1.sh && eval 'aws logs   filter-log-events --x '\"'\"'y'\"'\"''",
		"  201   100       05:00 /bin/zsh -c source /Users/x/.claude/shell-snapshots/snapshot-zsh-1.sh && eval 'sleep 600 && echo old'",
		"  300   100       00:41 /bin/sh -c comms porter hook --harness claude",
		"  301   300       00:41 comms porter hook --harness claude",
		"  400     1       00:10 /bin/zsh -c source /Users/x/.claude/shell-snapshots/snapshot-zsh-9.sh && eval 'make deploy-everything'",
	}, "\n")
	needle := bashNeedle("aws logs   filter-log-events --x 'y'\nsecond line")
	if needle != "aws logs   filter-log-events --x" {
		t.Fatalf("needle: %q", needle)
	}
	if !bashToolInListing(listing, 301, needle, 45*time.Second) {
		t.Fatal("running command not found")
	}
	if bashToolInListing(listing, 301, needle, 30*time.Second) {
		t.Fatal("a process older than the prompt matched")
	}
	if bashToolInListing(listing, 301, bashNeedle("sleep 600 && echo old"), 45*time.Second) {
		t.Fatal("an earlier command of the session matched")
	}
	if bashToolInListing(listing, 301, bashNeedle("make deploy-everything"), 45*time.Second) {
		t.Fatal("another session's command matched")
	}
	if bashNeedle("ls -la") != "" || bashNeedle("'quoted' first") != "" {
		t.Fatal("short needles must not match anything")
	}
	for in, want := range map[string]time.Duration{"00:05": 5 * time.Second, "01:02:03": 3723 * time.Second, "2-00:00:01": 48*time.Hour + time.Second} {
		if got, ok := parseElapsed(in); !ok || got != want {
			t.Fatalf("parseElapsed(%q) = %v %v", in, got, ok)
		}
	}
	if _, ok := parseElapsed("x"); ok {
		t.Fatal("bad etime accepted")
	}
}

func TestParseFocus(t *testing.T) {
	for front, want := range map[string]focusState{"": focusUnknown, "none": focusUnknown, "back": focusElsewhere, "T1": focusHere, "T2": focusElsewhere} {
		if got := parseFocus(front, "T1"); got != want {
			t.Fatalf("parseFocus(%q) = %v, want %v", front, got, want)
		}
	}
}

func TestPromptWatchSettlesOnToolResultOrLaterPrompt(t *testing.T) {
	dataDir, _ := porterTestEnv(t)
	env := porterEnv{dataDir: dataDir}
	transcript := filepath.Join(t.TempDir(), "s.jsonl")
	transcriptLine(t, transcript, toolUseLine("toolu_old", "ls"))
	transcriptLine(t, transcript, toolResultLine("toolu_old"))
	transcriptLine(t, transcript, toolUseLine("toolu_now", "ls"))
	in := hookInput{SessionID: "c1", TranscriptPath: transcript, ToolName: "Bash", ToolInput: map[string]any{"command": "ls"}}
	w := newPromptWatch(env, in)
	if w.toolUseID != "toolu_now" {
		t.Fatalf("tool use: %q", w.toolUseID)
	}
	if w.settled() {
		t.Fatal("open prompt reported settled")
	}
	// Unrelated lines (queued messages, another tool's result) do not settle it.
	transcriptLine(t, transcript, map[string]any{"type": "queue-operation", "content": "hello"})
	transcriptLine(t, transcript, toolResultLine("toolu_other"))
	if w.settled() {
		t.Fatal("unrelated lines settled the prompt")
	}
	transcriptLine(t, transcript, toolResultLine("toolu_now"))
	if !w.settled() {
		t.Fatal("tool result did not settle the prompt")
	}
	w.done()

	// The tool call may reach the transcript after the hook starts.
	late := filepath.Join(t.TempDir(), "late.jsonl")
	in.TranscriptPath = late
	w = newPromptWatch(env, in)
	if w.toolUseID != "" || w.settled() {
		t.Fatal("empty transcript")
	}
	transcriptLine(t, late, toolUseLine("toolu_late", "ls"))
	if w.settled() || w.toolUseID != "toolu_late" {
		t.Fatalf("late tool use: %q", w.toolUseID)
	}
	// A later prompt of the same session replaces this one.
	next := newPromptWatch(env, in)
	if !w.settled() || next.settled() {
		t.Fatal("a later prompt must settle the earlier one only")
	}
	w.done()
	if _, err := os.Stat(next.nonceFile); err != nil {
		t.Fatal("the earlier watch removed the later prompt's marker")
	}
	next.done()
	if _, err := os.Stat(next.nonceFile); !os.IsNotExist(err) {
		t.Fatal("marker left behind")
	}
}

func TestHookAsksPhoneWhenSessionIsNotInFront(t *testing.T) {
	dataDir, cfg := porterTestEnv(t)
	writeConfig(t, cfg, func(c *porter.Config) { c.IdleThreshold = 40 * time.Millisecond; c.AskTimeout = 2 * time.Second })
	var focus atomic.Int32
	focus.Store(int32(focusElsewhere))
	promptTestClock(t, &focus)
	var asked []comms.PorterQuestionRequest
	a, _ := testApp(t, fakeQuestions(t, comms.PorterQuestion{ID: "ntf_1", State: "answered", Choice: "Allow", By: "m_phone"}, &asked))
	in := `{"session_id":"c1","hook_event_name":"PermissionRequest","tool_name":"Bash","tool_input":{"command":"npm install"}}`
	start := time.Now()
	if out := runHook(t, a, dataDir, "claude", in); !strings.Contains(out, `"behavior":"allow"`) {
		t.Fatalf("unfocused → phone allow: %q", out)
	}
	if waited := time.Since(start); waited < 40*time.Millisecond {
		t.Fatalf("asked before the grace period: %v", waited)
	}
	if len(asked) != 1 || asked[0].Agent != "c1" || asked[0].TimeoutMS <= 0 || asked[0].TimeoutMS > 2000 {
		t.Fatalf("question: %+v", asked)
	}
	if r := lastAudit(t, dataDir); r.Mode != "auto:unfocused" || r.Result != "allow" {
		t.Fatalf("audit: %+v", r)
	}
}

func TestHookStaysQuietWhileSessionIsInFront(t *testing.T) {
	dataDir, cfg := porterTestEnv(t)
	writeConfig(t, cfg, func(c *porter.Config) { c.IdleThreshold = 40 * time.Millisecond; c.AskTimeout = 200 * time.Millisecond })
	var focus atomic.Int32
	focus.Store(int32(focusHere))
	promptTestClock(t, &focus)
	state := porter.Store{Path: filepath.Join(dataDir, "porter", "state.json")}
	var asked []comms.PorterQuestionRequest
	a, _ := testApp(t, fakeQuestions(t, comms.PorterQuestion{ID: "ntf_1", State: "answered", Choice: "Allow"}, &asked))
	transcript := filepath.Join(t.TempDir(), "s.jsonl")
	transcriptLine(t, transcript, toolUseLine("toolu_1", "ls"))
	in := fmt.Sprintf(`{"session_id":"c1","hook_event_name":"PermissionRequest","tool_name":"Bash","tool_input":{"command":"ls"},"transcript_path":%q}`, transcript)

	// Answered at the terminal: no question, no status push, quick return.
	go func() {
		time.Sleep(60 * time.Millisecond)
		transcriptLine(t, transcript, toolResultLine("toolu_1"))
	}()
	start := time.Now()
	if out := runHook(t, a, dataDir, "claude", in); !strings.Contains(out, `"behavior":"ask"`) || len(asked) != 0 {
		t.Fatalf("in front: %q %d", out, len(asked))
	}
	if waited := time.Since(start); waited > 400*time.Millisecond {
		t.Fatalf("did not notice the terminal answer: %v", waited)
	}
	if r := lastAudit(t, dataDir); r.Mode != "auto:present" || r.Result != "terminal" {
		t.Fatalf("audit: %+v", r)
	}
	st, _ := state.Load()
	if ag := st.Agents["c1"]; ag.Status != porter.StatusRunning {
		t.Fatalf("an agent answered at the terminal must read as running again: %+v", ag)
	}

	// The allowed command is seen running before it has a result.
	transcriptLine(t, transcript, toolUseLine("toolu_long", "ls"))
	started := time.Now().Add(60 * time.Millisecond)
	bashToolRunning = func(string, time.Time) bool { return time.Now().After(started) }
	if out := runHook(t, a, dataDir, "claude", in); !strings.Contains(out, `"behavior":"ask"`) || len(asked) != 0 {
		t.Fatalf("command started: %q %d", out, len(asked))
	}
	if r := lastAudit(t, dataDir); r.Result != "terminal" {
		t.Fatalf("audit: %+v", r)
	}
	bashToolRunning = func(string, time.Time) bool { return false }

	// Left unanswered in front until time runs out: nobody was asked, so the
	// status push goes out.
	transcriptLine(t, transcript, toolUseLine("toolu_2", "ls"))
	if out := runHook(t, a, dataDir, "claude", in); !strings.Contains(out, `"behavior":"ask"`) || len(asked) != 0 {
		t.Fatalf("unanswered in front: %q %d", out, len(asked))
	}
	if r := lastAudit(t, dataDir); r.Mode != "auto:present" || r.Result != "ask" {
		t.Fatalf("audit: %+v", r)
	}
	st, _ = state.Load()
	if ag := st.Agents["c1"]; ag.Status != porter.StatusNeedsYou || st.PhoneAsked(*ag) {
		t.Fatalf("unanswered prompt left the push suppressed: %+v", ag)
	}

	// Looking away later in the wait still asks the phone.
	transcriptLine(t, transcript, toolUseLine("toolu_3", "ls"))
	go func() {
		time.Sleep(80 * time.Millisecond)
		focus.Store(int32(focusElsewhere))
	}()
	if out := runHook(t, a, dataDir, "claude", in); !strings.Contains(out, `"behavior":"allow"`) || len(asked) != 1 {
		t.Fatalf("looked away: %q %d", out, len(asked))
	}
}

func TestHookWithdrawsPhoneQuestionWhenTerminalAnswers(t *testing.T) {
	dataDir, cfg := porterTestEnv(t)
	writeConfig(t, cfg, func(c *porter.Config) { c.Approvals = porter.ApprovalsPhone; c.AskTimeout = 3 * time.Second })
	var focus atomic.Int32
	promptTestClock(t, &focus)
	transcript := filepath.Join(t.TempDir(), "s.jsonl")
	transcriptLine(t, transcript, toolUseLine("toolu_1", "ls"))
	var mu sync.Mutex
	withdrawn := false
	a, _ := testApp(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == "POST" && r.URL.Path == "/v1/porter/questions":
			w.WriteHeader(202)
			json.NewEncoder(w).Encode(comms.PorterQuestion{ID: "ntf_1", State: "pending"})
			// The owner answers at the terminal while the phone is asked.
			go func() {
				time.Sleep(50 * time.Millisecond)
				transcriptLine(t, transcript, toolResultLine("toolu_1"))
			}()
		case r.Method == "GET" && r.URL.Path == "/v1/porter/questions/ntf_1":
			select {
			case <-r.Context().Done():
			case <-time.After(2 * time.Second):
			}
			json.NewEncoder(w).Encode(comms.PorterQuestion{ID: "ntf_1", State: "pending"})
		case r.Method == "DELETE" && r.URL.Path == "/v1/porter/questions/ntf_1":
			mu.Lock()
			withdrawn = true
			mu.Unlock()
			json.NewEncoder(w).Encode(comms.PorterQuestion{ID: "ntf_1", State: "cancelled"})
		case bindings(w, r):
		default:
			w.WriteHeader(404)
			io.WriteString(w, `{"code":"not_found","error":"x"}`)
		}
	}))
	in := fmt.Sprintf(`{"session_id":"c1","hook_event_name":"PermissionRequest","tool_name":"Bash","tool_input":{"command":"ls"},"transcript_path":%q}`, transcript)
	start := time.Now()
	if out := runHook(t, a, dataDir, "claude", in); !strings.Contains(out, `"behavior":"ask"`) {
		t.Fatalf("terminal answered first: %q", out)
	}
	if waited := time.Since(start); waited > time.Second {
		t.Fatalf("question was not withdrawn promptly: %v", waited)
	}
	mu.Lock()
	defer mu.Unlock()
	if !withdrawn {
		t.Fatal("phone question left open after the terminal answered")
	}
	if r := lastAudit(t, dataDir); r.Result != "terminal" || r.ID != "ntf_1" {
		t.Fatalf("audit: %+v", r)
	}
	if d := loadAgents(t, dataDir)["c1"].LastDecision; d == nil || d.AnsweredBy != porter.AnsweredByTerminal {
		t.Fatalf("decision: %+v", d)
	}
}

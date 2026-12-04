package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/joaohts/comms/internal/client"
	"github.com/joaohts/comms/internal/comms"
	"github.com/joaohts/comms/internal/porter"
)

// hookInput is the subset of Claude Code / Codex hook stdin porter reads.
type hookInput struct {
	SessionID        string          `json:"session_id"`
	Cwd              string          `json:"cwd"`
	Event            string          `json:"hook_event_name"`
	NotificationType string          `json:"notification_type"`
	Message          string          `json:"message"`
	ToolName         string          `json:"tool_name"`
	ToolInput        map[string]any  `json:"tool_input"`
	AgentID          string          `json:"agent_id"`
	AgentType        string          `json:"agent_type"`
	SessionTitle     string          `json:"session_title"`
	TranscriptPath   string          `json:"transcript_path"`
	AgentTranscript  string          `json:"agent_transcript_path"`
	ErrorType        string          `json:"error_type"`
	Error            json.RawMessage `json:"error"`
}

// errorKind is a StopFailure's error type: error_type, falling back to the
// older error field.
func errorKind(in hookInput) string {
	if k := strings.TrimSpace(in.ErrorType); k != "" {
		return clipText(k, 60)
	}
	var s string
	if json.Unmarshal(in.Error, &s) == nil && strings.TrimSpace(s) != "" {
		return clipText(strings.TrimSpace(s), 60)
	}
	var o struct {
		Type string `json:"type"`
	}
	if json.Unmarshal(in.Error, &o) == nil && o.Type != "" {
		return clipText(o.Type, 60)
	}
	return "unknown"
}

// subagentTranscript is where Claude keeps a real subagent's transcript.
// Claude's internal helpers fire SubagentStop without one.
func subagentTranscript(in hookInput) string {
	if in.AgentTranscript != "" {
		return in.AgentTranscript
	}
	if in.TranscriptPath == "" || in.AgentID == "" {
		return ""
	}
	return filepath.Join(strings.TrimSuffix(in.TranscriptPath, ".jsonl"), "subagents", "agent-"+in.AgentID+".jsonl")
}

// hookEvent maps a hook to a porter event; ok is false for hooks porter
// does not track. Subagent hooks fire in the parent and get their own row.
func hookEvent(in hookInput, harness string) (porter.Event, bool) {
	e := porter.Event{Agent: in.SessionID, Harness: harness, Title: in.SessionTitle, Transcript: in.TranscriptPath}
	if in.Cwd != "" {
		e.Project = filepath.Base(in.Cwd)
	}
	switch in.Event {
	case "SessionStart":
		e.Kind = porter.KindStart
	case "UserPromptSubmit":
		e.Kind = porter.KindPrompt
	case "Notification":
		switch in.NotificationType {
		case "permission_prompt":
			e.Kind, e.Needs = porter.KindNeeds, &porter.Needs{Kind: "permission", Text: clipText(in.Message, 120)}
		case "elicitation_dialog", "elicitation_url_dialog", "agent_needs_input":
			e.Kind, e.Needs = porter.KindNeeds, &porter.Needs{Kind: "input", Text: clipText(in.Message, 120)}
		default:
			return e, false
		}
	case "Elicitation":
		e.Kind, e.Needs = porter.KindNeeds, &porter.Needs{Kind: "input", Text: clipText(in.Message, 120)}
	case "PermissionRequest":
		e.Kind, e.Needs = porter.KindNeeds, &porter.Needs{Kind: "permission", Text: toolText(in, 120)}
	case "Stop":
		e.Kind = porter.KindStop
	case "StopFailure":
		e.Kind, e.Error = porter.KindError, &porter.ErrorInfo{Kind: errorKind(in)}
	case "SessionEnd":
		e.Kind = porter.KindEnd
	case "SubagentStart", "SubagentStop":
		if in.AgentID == "" {
			return e, false
		}
		e.Parent, e.Agent, e.AgentType, e.Title = in.SessionID, in.AgentID, in.AgentType, ""
		// A subagent's liveness follows its own transcript, not the parent's.
		e.Transcript = in.AgentTranscript
		if harness == "claude" {
			e.Transcript = subagentTranscript(in)
		}
		e.Kind = porter.KindPrompt
		if in.Event == "SubagentStop" {
			e.Kind = porter.KindStop
			if harness == "claude" {
				if p := subagentTranscript(in); p != "" {
					if _, err := os.Stat(p); err != nil {
						return e, false
					}
				}
			}
		}
	default:
		return e, false
	}
	return e, e.Agent != ""
}

// toolText is a short description of a tool call, never its full input.
func toolText(in hookInput, n int) string {
	detail := ""
	for _, k := range []string{"command", "file_path", "url", "pattern", "query", "description", "path"} {
		if v, ok := in.ToolInput[k].(string); ok && v != "" {
			detail = v
			break
		}
	}
	name := in.ToolName
	if name == "" {
		name = "tool"
	}
	if detail == "" {
		return clipText(name, n)
	}
	return clipText(name+": "+strings.Join(strings.Fields(detail), " "), n)
}

// porterHook is the Claude Code / Codex hook. It never fails the harness:
// errors are swallowed, and a PermissionRequest falls back to "ask".
func (a *app) porterHook(ctx context.Context, env porterEnv, args []string) error {
	f := flags("porter hook")
	harness := f.String("harness", "claude", "")
	if err := parse(f, args); err != nil {
		return err
	}
	if *harness != "claude" && *harness != "codex" {
		return usageError("--harness must be claude or codex")
	}
	reply := func(v any) error {
		if v == nil {
			if *harness != "codex" {
				return nil
			}
			v = map[string]any{} // Codex lifecycle hooks expect a JSON reply.
		}
		return json.NewEncoder(a.out).Encode(v)
	}
	if a.getenv("AGENT_MONITOR_INTERNAL") != "" {
		return reply(nil)
	}
	raw, _ := io.ReadAll(io.LimitReader(a.in, 4<<20))
	var in hookInput
	if json.Unmarshal(raw, &in) != nil {
		return reply(nil)
	}
	e, ok := hookEvent(in, *harness)
	if !ok {
		return reply(nil)
	}
	if in.Event == "PermissionRequest" && *harness == "claude" {
		decision := a.permissionRequest(ctx, env, in, e)
		return reply(map[string]any{"hookSpecificOutput": map[string]any{"hookEventName": "PermissionRequest", "decision": map[string]string{"behavior": decision}}})
	}
	if _, err := applyEvent(env.state, e); err != nil {
		fmt.Fprintln(a.errOut, "porter hook:", err)
	}
	return reply(nil)
}

// permissionRequest records the needs_you event and decides the prompt:
// allow | deny | ask. Claude keeps its terminal dialog open and answerable
// while this hook runs, so "the phone is asked" always means "the phone too".
//
// When the phone is, or may yet be, asked, the needs_you transition is marked
// so porter sends the permission notify's push and not also the agent-status
// push; if no question goes out and the prompt is still open, the event is
// recorded again unmarked so the status push still goes out.
func (a *app) permissionRequest(ctx context.Context, env porterEnv, in hookInput, e porter.Event) string {
	cfg, route := a.approvalRoute(env, in)
	_, err := applyEvent(env.state, e, func(s *porter.State, ag *porter.Agent) {
		if route != routeTerminal {
			s.MarkPhoneAsk(ag)
		}
	})
	if err != nil {
		fmt.Fprintln(a.errOut, "porter hook:", err)
	}
	if route == routeTerminal {
		return "ask"
	}
	watch := newPromptWatch(env, in)
	defer watch.done()
	deadline := time.Now().Add(cfg.AskTimeout + promptBudgetOver)
	mode := cfg.Approvals
	if route == routeWatch {
		var settled bool
		if mode, settled = a.awaitPhoneTurn(ctx, cfg, in, watch, deadline); mode == "" {
			record := auditRecord{Kind: porter.NotifyPermission, Agent: in.SessionID, Text: toolText(in, 300), Mode: "auto:present", Result: "ask"}
			if settled {
				record.Result = "terminal"
				a.resumedAtTerminal(env, in, e, watch)
			} else {
				applyEvent(env.state, e) // still open and nobody was asked: let the status push go
			}
			audit(env, record)
			return "ask"
		}
	}
	timeout := cfg.AskTimeout
	if route == routeWatch {
		timeout = min(timeout, time.Until(deadline))
	}
	decision, sent := a.askPhone(ctx, env, in, mode, timeout, watch)
	if !sent {
		applyEvent(env.state, e)
	}
	if decision != "ask" {
		// Answered remotely: the agent resumes (or reports the denial).
		applyEvent(env.state, porter.Event{Agent: in.SessionID, Harness: e.Harness, Kind: porter.KindPrompt})
	}
	return decision
}

// resumedAtTerminal records that the agent went on after its prompt was
// answered at the terminal: no hook fires for that, and the agent would
// otherwise read as needing the owner until its turn ends. A prompt replaced
// by a later one is left alone: the later prompt owns the state.
func (a *app) resumedAtTerminal(env porterEnv, in hookInput, e porter.Event, watch *promptWatch) {
	if watch.settledBy() == settledSuperseded {
		return
	}
	applyEvent(env.state, porter.Event{Agent: in.SessionID, Harness: e.Harness, Kind: porter.KindPrompt})
}

type approvalRouteKind int

const (
	routeTerminal approvalRouteKind = iota // terminal only
	routePhone                             // ask the phone now
	routeWatch                             // owner present: ask the phone once they are not looking
)

// approvalRoute reports where a PermissionRequest goes, auditing the ones
// that stay at the terminal.
func (a *app) approvalRoute(env porterEnv, in hookInput) (porter.Config, approvalRouteKind) {
	cfg, err := porter.LoadConfig(porter.ConfigPath())
	record := auditRecord{Kind: porter.NotifyPermission, Agent: in.SessionID, Text: toolText(in, 300), Mode: cfg.Approvals, Result: "ask"}
	if err != nil || !cfg.Exists {
		record.Mode = "unconfigured"
		audit(env, record)
		return cfg, routeTerminal
	}
	switch cfg.Approvals {
	case porter.ApprovalsTerminal:
		audit(env, record)
		return cfg, routeTerminal
	case porter.ApprovalsAuto:
		if idle, ok := hidIdle(); ok && idle < cfg.IdleThreshold {
			// At the machine. Where the session's terminal is known, the
			// prompt is watched; elsewhere it stays at the terminal.
			if sessionFocus(in.SessionID) == focusUnknown {
				record.Mode = "auto:present"
				audit(env, record)
				return cfg, routeTerminal
			}
			return cfg, routeWatch
		}
	}
	return cfg, routePhone
}

// awaitPhoneTurn waits, with the owner at the machine, until the phone
// should be asked too: the machine went idle ("auto:away"), or the prompt
// has waited the grace period and the session's terminal is not the one in
// front ("auto:unfocused"). It returns "" when that never happened: the
// prompt was settled at the terminal (settled true) or time ran out.
func (a *app) awaitPhoneTurn(ctx context.Context, cfg porter.Config, in hookInput, watch *promptWatch, deadline time.Time) (mode string, settled bool) {
	start := time.Now()
	grace := promptGrace(cfg.IdleThreshold)
	for {
		if watch.settled() {
			return "", true
		}
		if time.Until(deadline) < promptMinWindow {
			return "", false
		}
		if idle, ok := hidIdle(); !ok || idle >= cfg.IdleThreshold {
			return "auto:away", false
		}
		if time.Since(start) >= grace && sessionFocus(in.SessionID) == focusElsewhere {
			return "auto:unfocused", false
		}
		select {
		case <-ctx.Done():
			return "", false
		case <-time.After(promptTick):
		}
	}
}

// askPhone asks the approvers: allow | deny | ask, withdrawing the question
// when the prompt is settled at the terminal first. sent is false when no
// question went out (node down, no approver reachable).
func (a *app) askPhone(ctx context.Context, env porterEnv, in hookInput, mode string, timeout time.Duration, watch *promptWatch) (decision string, sent bool) {
	if mode == porter.ApprovalsAuto {
		mode = "auto:away"
	}
	if a.c == nil {
		a.c = client.New(env.socket)
		defer a.c.Close()
	}
	ctx, cancel := context.WithTimeout(ctx, timeout+5*time.Second)
	defer cancel()
	// The watcher only reads files; the client stays with this goroutine.
	stop, stopped, tick := make(chan struct{}), make(chan struct{}), promptTick
	defer func() { close(stop); <-stopped }()
	go func() {
		defer close(stopped)
		for {
			select {
			case <-stop:
				return
			case <-time.After(tick):
				if watch.settled() {
					cancel()
					return
				}
			}
		}
	}()
	q := comms.PorterQuestionRequest{Kind: porter.NotifyPermission, Text: toolText(in, 300), Agent: in.SessionID, TimeoutMS: timeout.Milliseconds()}
	out, err := a.question(ctx, q)
	record := auditRecord{Kind: q.Kind, ID: out.ID, Agent: q.Agent, Text: clipText(q.Text, 300), Mode: mode, By: out.By, Result: "timeout"}
	switch {
	case err != nil && out.ID != "" && ctx.Err() != nil && watch.settled():
		// Withdrawn because the terminal answered.
		out.State, record.Result = "cancelled", "terminal"
		defer a.resumedAtTerminal(env, in, porter.Event{Harness: "claude"}, watch)
	case err != nil:
		record.Result, record.Error = "error", err.Error()
		audit(env, record)
		return "ask", out.ID != ""
	case out.State == "answered" && out.Choice == "Allow":
		record.Result = "allow"
	case out.State == "answered" && out.Choice == "Deny":
		record.Result = "deny"
	case out.State == "cancelled":
		record.Result = "cancelled"
	}
	audit(env, record)
	recordDecision(env, q.Agent, out)
	if record.Result == "allow" || record.Result == "deny" {
		return record.Result, true
	}
	return "ask", true
}

var hidIdleTime = regexp.MustCompile(`"HIDIdleTime"\s*=\s*(\d+)`)

// hidIdle reports time since the last keyboard/mouse input. It is false on
// machines without a display session (Linux, headless), which ask the phone.
var hidIdle = func() (time.Duration, bool) {
	if runtime.GOOS != "darwin" {
		return 0, false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "ioreg", "-c", "IOHIDSystem", "-d", "4").Output()
	if err != nil {
		return 0, false
	}
	return parseHIDIdle(out)
}

func parseHIDIdle(out []byte) (time.Duration, bool) {
	m := hidIdleTime.FindSubmatch(out)
	if m == nil {
		return 0, false
	}
	ns, err := strconv.ParseInt(string(m[1]), 10, 64)
	if err != nil {
		return 0, false
	}
	return time.Duration(ns), true
}

// Hook events registered per harness.
var (
	claudeHookEvents = []string{"SessionStart", "UserPromptSubmit", "Notification", "PermissionRequest", "Elicitation", "Stop", "StopFailure", "SessionEnd", "SubagentStart", "SubagentStop"}
	codexHookEvents  = []string{"SessionStart", "UserPromptSubmit", "PermissionRequest", "Stop", "SessionEnd", "SubagentStart", "SubagentStop"}
)

const hookMarker = " porter hook"

func (a *app) porterInstallHooks(env porterEnv, args []string) error {
	f := flags("porter install-hooks")
	uninstall := f.Bool("uninstall", false, "")
	bin := f.String("bin", "", "")
	if err := parse(f, args); err != nil {
		return err
	}
	if f.NArg() > 0 {
		return usageError("usage: comms porter install-hooks [--uninstall] [--bin PATH]")
	}
	if *bin == "" {
		exe, err := os.Executable()
		if err != nil {
			return err
		}
		if resolved, err := filepath.EvalSymlinks(exe); err == nil {
			exe = resolved
		}
		*bin = exe
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return err
	}
	cfg, err := porter.LoadConfig(porter.ConfigPath())
	if err != nil {
		return err
	}
	base := shellQuote(*bin)
	if def := comms.DefaultConfig().DataDir; filepath.Clean(env.dataDir) != filepath.Clean(def) {
		base += " --data-dir " + shellQuote(env.dataDir)
	}
	// Claude's command-hook default timeout is 600 s; a PermissionRequest
	// hook must outlive ask_timeout so the hook, not Claude, decides "ask".
	permTimeout := int((cfg.AskTimeout + 60*time.Second).Seconds())
	results := []map[string]any{}
	targets := []struct {
		path, harness string
		events        []string
		timeout       bool
		create        bool
	}{
		{filepath.Join(home, ".claude", "settings.json"), "claude", claudeHookEvents, true, true},
		{filepath.Join(home, ".codex", "hooks.json"), "codex", codexHookEvents, false, dirExists(filepath.Join(home, ".codex"))},
	}
	for _, t := range targets {
		if _, err := os.Stat(t.path); err != nil && !t.create {
			continue
		}
		cmd := base + " porter hook --harness " + t.harness
		var timeouts map[string]int
		if t.timeout {
			timeouts = map[string]int{"PermissionRequest": permTimeout}
		}
		changed, backup, err := editHooks(t.path, cmd, t.events, timeouts, *uninstall)
		if err != nil {
			return fmt.Errorf("%s: %w", t.path, err)
		}
		results = append(results, map[string]any{"file": t.path, "changed": changed, "backup": backup})
	}
	return a.output(map[string]any{"hooks": results, "uninstall": *uninstall})
}

func dirExists(p string) bool { i, err := os.Stat(p); return err == nil && i.IsDir() }

func shellQuote(s string) string {
	if s != "" && strings.Trim(s, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789/._-+=:@") == "" {
		return s
	}
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

// editHooks removes porter's hook entries from a Claude/Codex hooks file and,
// unless uninstalling, adds one entry per event. Other content keeps its
// order and formatting of values; the file is backed up before any change.
func editHooks(path, cmd string, events []string, timeouts map[string]int, uninstall bool) (bool, string, error) {
	orig, err := os.ReadFile(path)
	if err != nil && !os.IsNotExist(err) {
		return false, "", err
	}
	top := &orderedObject{}
	if len(bytes.TrimSpace(orig)) > 0 {
		if top, err = parseOrdered(orig); err != nil {
			return false, "", err
		}
	}
	hooks := &orderedObject{}
	if raw, ok := top.get("hooks"); ok {
		if hooks, err = parseOrdered(raw); err != nil {
			return false, "", fmt.Errorf("hooks: %w", err)
		}
	}
	for _, name := range slices.Clone(hooks.keys) {
		raw, _ := hooks.get(name)
		var groups []json.RawMessage
		if json.Unmarshal(raw, &groups) != nil {
			continue
		}
		kept := []json.RawMessage{}
		for _, g := range groups {
			if !bytes.Contains(g, []byte(hookMarker)) {
				kept = append(kept, g)
				continue
			}
			if g = withoutPorter(g); g != nil {
				kept = append(kept, g)
			}
		}
		if len(kept) == 0 {
			hooks.del(name)
		} else {
			hooks.set(name, marshalJSON(kept))
		}
	}
	if !uninstall {
		for _, name := range events {
			entry := map[string]any{"type": "command", "command": cmd}
			if t := timeouts[name]; t > 0 {
				entry["timeout"] = t
			} else if timeouts != nil {
				entry["timeout"] = 30
			}
			var groups []json.RawMessage
			if raw, ok := hooks.get(name); ok {
				json.Unmarshal(raw, &groups)
			}
			groups = append(groups, marshalJSON(map[string]any{"hooks": []any{entry}}))
			hooks.set(name, marshalJSON(groups))
		}
	}
	if len(hooks.keys) == 0 {
		top.del("hooks")
	} else {
		top.set("hooks", hooks.encode(""))
	}
	out := top.encode("")
	out = append(out, '\n')
	if bytes.Equal(out, orig) || (len(orig) == 0 && uninstall) {
		return false, "", nil
	}
	if canon(out) == canon(orig) {
		return false, "", nil
	}
	backup := ""
	if len(orig) > 0 {
		backup = path + ".bak-porter-" + time.Now().Format("20060102-150405")
		if err := os.WriteFile(backup, orig, 0o600); err != nil {
			return false, "", err
		}
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return false, "", err
	}
	tmp := path + ".porter-tmp"
	if err := os.WriteFile(tmp, out, 0o600); err != nil {
		return false, "", err
	}
	return true, backup, os.Rename(tmp, path)
}

// withoutPorter drops porter's commands from one matcher group; nil when
// nothing else remains in it.
func withoutPorter(g json.RawMessage) json.RawMessage {
	obj, err := parseOrdered(g)
	if err != nil {
		return g
	}
	raw, _ := obj.get("hooks")
	var entries []json.RawMessage
	if json.Unmarshal(raw, &entries) != nil {
		return g
	}
	kept := []json.RawMessage{}
	for _, e := range entries {
		var v struct {
			Command string `json:"command"`
		}
		json.Unmarshal(e, &v)
		if !strings.Contains(v.Command, hookMarker) {
			kept = append(kept, e)
		}
	}
	if len(kept) == 0 {
		return nil
	}
	obj.set("hooks", marshalJSON(kept))
	return obj.encode("")
}

func canon(b []byte) string {
	var v any
	if json.Unmarshal(b, &v) != nil {
		return string(b)
	}
	return string(marshalJSON(v))
}

func marshalJSON(v any) json.RawMessage {
	b, _ := json.Marshal(v)
	return b
}

// orderedObject is a JSON object that keeps its key order.
type orderedObject struct {
	keys []string
	vals map[string]json.RawMessage
}

func parseOrdered(b []byte) (*orderedObject, error) {
	d := json.NewDecoder(bytes.NewReader(b))
	t, err := d.Token()
	if err != nil {
		return nil, err
	}
	if t != json.Delim('{') {
		return nil, fmt.Errorf("expected a JSON object")
	}
	o := &orderedObject{vals: map[string]json.RawMessage{}}
	for d.More() {
		t, err := d.Token()
		if err != nil {
			return nil, err
		}
		k, _ := t.(string)
		var v json.RawMessage
		if err := d.Decode(&v); err != nil {
			return nil, err
		}
		o.set(k, v)
	}
	if _, err := d.Token(); err != nil {
		return nil, err
	}
	return o, nil
}

func (o *orderedObject) get(k string) (json.RawMessage, bool) { v, ok := o.vals[k]; return v, ok }
func (o *orderedObject) set(k string, v json.RawMessage) {
	if o.vals == nil {
		o.vals = map[string]json.RawMessage{}
	}
	if _, ok := o.vals[k]; !ok {
		o.keys = append(o.keys, k)
	}
	o.vals[k] = v
}
func (o *orderedObject) del(k string) {
	if _, ok := o.vals[k]; !ok {
		return
	}
	delete(o.vals, k)
	for i, v := range o.keys {
		if v == k {
			o.keys = append(o.keys[:i], o.keys[i+1:]...)
			break
		}
	}
}

// encode writes the object indented by two spaces per level.
func (o *orderedObject) encode(prefix string) json.RawMessage {
	if len(o.keys) == 0 {
		return json.RawMessage("{}")
	}
	var b bytes.Buffer
	b.WriteString("{\n")
	for i, k := range o.keys {
		var v bytes.Buffer
		if json.Indent(&v, o.vals[k], prefix+"  ", "  ") != nil {
			v.Write(o.vals[k])
		}
		fmt.Fprintf(&b, "%s  %s: %s", prefix, marshalJSON(k), v.Bytes())
		if i < len(o.keys)-1 {
			b.WriteString(",")
		}
		b.WriteString("\n")
	}
	b.WriteString(prefix + "}")
	return b.Bytes()
}

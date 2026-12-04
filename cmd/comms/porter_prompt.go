package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Claude Code shows its terminal permission dialog while the PermissionRequest
// hook is still running, and applies whichever answers first: the dialog or
// the hook's decision. It does not tell the hook when the dialog was answered.
// So the hook can keep the terminal prompt live, decide later whether the
// phone should be asked too, and has to find out on its own that the owner
// answered at the terminal.

// Timing of the watch a PermissionRequest hook keeps. The hook's installed
// timeout is ask_timeout + 60 s; the budget leaves room under it.
var (
	promptTick       = 2 * time.Second
	promptBudgetOver = 50 * time.Second // the hook returns by ask_timeout + this
	promptMinWindow  = 20 * time.Second // do not ask the phone with less time left
	promptGraceMax   = 45 * time.Second
)

// promptGrace is how long a prompt waits unanswered, with the owner at the
// machine but looking elsewhere, before the phone is asked too.
func promptGrace(idleThreshold time.Duration) time.Duration {
	return min(idleThreshold, promptGraceMax)
}

type focusState int

const (
	focusUnknown focusState = iota
	focusHere
	focusElsewhere
)

// sessionFocus reports whether the terminal the session runs in is the one
// in front. It is known only for Ghostty sessions that Agent Monitor has
// mapped to a Ghostty terminal; anything else is focusUnknown.
var sessionFocus = func(sessionID string) focusState {
	// For trying the hook by hand outside a mapped Ghostty terminal.
	switch os.Getenv("COMMS_PORTER_FOCUS") {
	case "here":
		return focusHere
	case "elsewhere":
		return focusElsewhere
	}
	if runtime.GOOS != "darwin" || sessionID == "" {
		return focusUnknown
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return focusUnknown
	}
	raw, err := os.ReadFile(filepath.Join(home, ".claude", "agent-monitor-ghostty-map.json"))
	if err != nil {
		return focusUnknown
	}
	var terminals map[string]string
	if json.Unmarshal(raw, &terminals) != nil || terminals[sessionID] == "" {
		return focusUnknown
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	// "is running" keeps the script from launching Ghostty.
	out, err := exec.CommandContext(ctx, "osascript",
		"-e", `if application "Ghostty" is not running then return "none"`,
		"-e", `tell application "Ghostty"`,
		"-e", `if not frontmost then return "back"`,
		"-e", `return id of focused terminal of selected tab of front window`,
		"-e", `end tell`).Output()
	if err != nil {
		return focusUnknown
	}
	return parseFocus(strings.TrimSpace(string(out)), terminals[sessionID])
}

func parseFocus(front, mine string) focusState {
	switch front {
	case "", "none":
		return focusUnknown
	case "back":
		return focusElsewhere
	case mine:
		return focusHere
	}
	return focusElsewhere
}

// promptWatch finds out that a permission prompt was settled at the terminal:
// the tool call's result shows up in the transcript (a denial and an
// interrupt write one too), the allowed Bash command is seen running as a
// child of Claude, or a later prompt of the same session starts. A tool
// other than Bash that runs for long after being allowed writes its result
// only when it ends, so the watch can learn of that allow late.
type promptWatch struct {
	mu        sync.Mutex // settled is called by the hook and by its watcher
	paths     []string
	sizes     []int64
	name      string
	input     map[string]any
	toolUseID string
	nonceFile string
	nonce     string
	since     time.Time
}

// Why a prompt counts as settled.
const (
	settledResult     = "result"     // the tool call has a result
	settledStarted    = "started"    // the allowed command is running
	settledSuperseded = "superseded" // a later prompt of the session started
)

func newPromptWatch(env porterEnv, in hookInput) *promptWatch {
	w := &promptWatch{name: in.ToolName, input: in.ToolInput, since: time.Now()}
	for _, p := range []string{subagentPromptTranscript(in), in.TranscriptPath} {
		if p == "" {
			continue
		}
		size := int64(0)
		if st, err := os.Stat(p); err == nil {
			size = st.Size()
		}
		w.paths, w.sizes = append(w.paths, p), append(w.sizes, size)
	}
	var b [8]byte
	rand.Read(b[:])
	w.nonce = hex.EncodeToString(b[:])
	key := in.SessionID
	if in.AgentID != "" {
		key += "." + in.AgentID
	}
	if key = safeName(key); key != "" {
		w.nonceFile = env.path(filepath.Join("prompts", key))
		os.MkdirAll(filepath.Dir(w.nonceFile), 0o700)
		os.WriteFile(w.nonceFile, []byte(w.nonce), 0o600)
	}
	w.findToolUse()
	return w
}

// subagentPromptTranscript is the subagent's own transcript when the prompt
// comes from a subagent.
func subagentPromptTranscript(in hookInput) string {
	if in.AgentID == "" {
		return ""
	}
	return subagentTranscript(in)
}

func safeName(s string) string {
	var b strings.Builder
	for _, r := range s {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_' || r == '.' {
			b.WriteRune(r)
		}
	}
	return strings.Trim(b.String(), ".")
}

const promptTailBytes = 2 << 20

// readFrom returns the file's bytes from offset on, at most promptTailBytes
// of them, starting at a line boundary when offset is inside a line.
func readFrom(path string, offset int64) []byte {
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer f.Close()
	if offset < 0 {
		offset = 0
	}
	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		return nil
	}
	data, _ := io.ReadAll(io.LimitReader(f, promptTailBytes))
	if offset > 0 {
		if i := bytes.IndexByte(data, '\n'); i >= 0 {
			data = data[i+1:]
		}
	}
	return data
}

// findToolUse looks for the tool call this prompt is about: the last
// tool_use in the transcript with the hook's tool name and input.
func (w *promptWatch) findToolUse() {
	if w.toolUseID != "" || w.name == "" || w.input == nil {
		return
	}
	for i, path := range w.paths {
		lines := bytes.Split(readFrom(path, w.sizes[i]-promptTailBytes/2), []byte{'\n'})
		for j := len(lines) - 1; j >= 0; j-- {
			if !bytes.Contains(lines[j], []byte(`"tool_use"`)) {
				continue
			}
			var entry struct {
				Message struct {
					Content []struct {
						Type  string         `json:"type"`
						ID    string         `json:"id"`
						Name  string         `json:"name"`
						Input map[string]any `json:"input"`
					} `json:"content"`
				} `json:"message"`
			}
			if json.Unmarshal(lines[j], &entry) != nil {
				continue
			}
			for k := len(entry.Message.Content) - 1; k >= 0; k-- {
				c := entry.Message.Content[k]
				if c.Type == "tool_use" && c.ID != "" && c.Name == w.name && reflect.DeepEqual(c.Input, w.input) {
					w.toolUseID = c.ID
					return
				}
			}
		}
	}
}

// settled reports whether the prompt was answered at the terminal or
// replaced by a later one.
func (w *promptWatch) settled() bool { return w.settledBy() != "" }

// settledBy is why the prompt is settled, or "" while it is open.
func (w *promptWatch) settledBy() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.nonceFile != "" {
		if current, err := os.ReadFile(w.nonceFile); err == nil && string(current) != w.nonce {
			return settledSuperseded
		}
	}
	w.findToolUse()
	if w.toolUseID != "" {
		id, _ := json.Marshal(w.toolUseID)
		for _, needle := range [][]byte{[]byte(`"tool_use_id":` + string(id)), []byte(`"tool_use_id": ` + string(id))} {
			for i, path := range w.paths {
				if bytes.Contains(readFrom(path, w.sizes[i]-1), needle) {
					return settledResult
				}
			}
		}
	}
	if w.name == "Bash" {
		if command, _ := w.input["command"].(string); bashToolRunning(command, w.since) {
			return settledStarted
		}
	}
	return ""
}

// bashNeedle is the part of a Bash tool command that appears unchanged in
// the process Claude starts for it: its first line up to the first single
// quote (Claude passes the command inside single quotes). Too short a needle
// would match unrelated commands, so it is then empty and nothing is matched.
func bashNeedle(command string) string {
	command = strings.TrimSpace(command)
	if i := strings.IndexAny(command, "'\n"); i >= 0 {
		command = command[:i]
	}
	if len(command) > 80 {
		command = command[:80]
	}
	if command = strings.TrimSpace(command); len(command) < 8 {
		return ""
	}
	return command
}

// bashToolRunning reports whether Claude has started the Bash tool command
// since the prompt opened: a child of this hook's Claude process, begun
// after since, that sources Claude's shell snapshot and carries the command.
var bashToolRunning = func(command string, since time.Time) bool {
	needle := bashNeedle(command)
	if needle == "" || runtime.GOOS == "windows" {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "ps", "-axww", "-o", "pid=,ppid=,etime=,command=").Output()
	if err != nil {
		return false
	}
	return bashToolInListing(string(out), os.Getpid(), needle, time.Since(since)+2*time.Second)
}

// bashToolInListing looks in a `ps -o pid=,ppid=,etime=,command=` listing for
// the Bash tool process: a child of the nearest "claude" ancestor of self,
// running at most maxAge, whose command has the snapshot path and the needle.
func bashToolInListing(listing string, self int, needle string, maxAge time.Duration) bool {
	type process struct {
		ppid    int
		age     time.Duration
		command string
	}
	processes := map[int]process{}
	for _, line := range strings.Split(listing, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 4 {
			continue
		}
		pid, err1 := strconv.Atoi(fields[0])
		ppid, err2 := strconv.Atoi(fields[1])
		age, ok := parseElapsed(fields[2])
		if err1 != nil || err2 != nil || !ok {
			continue
		}
		processes[pid] = process{ppid: ppid, age: age, command: strings.Join(fields[3:], " ")}
	}
	claude := 0
	for pid, hops := processes[self].ppid, 0; pid > 1 && hops < 6; pid, hops = processes[pid].ppid, hops+1 {
		p, ok := processes[pid]
		if !ok {
			break
		}
		if filepath.Base(strings.Fields(p.command + " x")[0]) == "claude" {
			claude = pid
			break
		}
	}
	if claude == 0 {
		return false
	}
	needle = strings.Join(strings.Fields(needle), " ")
	for _, p := range processes {
		if p.ppid == claude && p.age <= maxAge && strings.Contains(p.command, "/shell-snapshots/") && strings.Contains(p.command, needle) {
			return true
		}
	}
	return false
}

// parseElapsed reads ps's etime: [[dd-]hh:]mm:ss.
func parseElapsed(s string) (time.Duration, bool) {
	days := 0
	if d, rest, ok := strings.Cut(s, "-"); ok {
		n, err := strconv.Atoi(d)
		if err != nil {
			return 0, false
		}
		days, s = n, rest
	}
	total := 0
	parts := strings.Split(s, ":")
	if len(parts) < 2 || len(parts) > 3 {
		return 0, false
	}
	for _, part := range parts {
		n, err := strconv.Atoi(part)
		if err != nil {
			return 0, false
		}
		total = total*60 + n
	}
	return time.Duration(days)*24*time.Hour + time.Duration(total)*time.Second, true
}

// done removes the watch's marker unless a later prompt owns it.
func (w *promptWatch) done() {
	if w.nonceFile == "" {
		return
	}
	if current, err := os.ReadFile(w.nonceFile); err == nil && string(current) == w.nonce {
		os.Remove(w.nonceFile)
	}
}

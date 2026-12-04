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
// interrupt write one too), or a later prompt of the same session starts.
// A tool that runs for long after being allowed writes its result only when
// it ends, so the watch can learn of an allow late; it never reports a
// prompt as settled while it is still open, unless a later prompt replaced it.
type promptWatch struct {
	mu        sync.Mutex // settled is called by the hook and by its watcher
	paths     []string
	sizes     []int64
	name      string
	input     map[string]any
	toolUseID string
	nonceFile string
	nonce     string
}

func newPromptWatch(env porterEnv, in hookInput) *promptWatch {
	w := &promptWatch{name: in.ToolName, input: in.ToolInput}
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
func (w *promptWatch) settled() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.nonceFile != "" {
		if current, err := os.ReadFile(w.nonceFile); err == nil && string(current) != w.nonce {
			return true
		}
	}
	w.findToolUse()
	if w.toolUseID == "" {
		return false
	}
	id, _ := json.Marshal(w.toolUseID)
	for _, needle := range [][]byte{[]byte(`"tool_use_id":` + string(id)), []byte(`"tool_use_id": ` + string(id))} {
		for i, path := range w.paths {
			if bytes.Contains(readFrom(path, w.sizes[i]-1), needle) {
				return true
			}
		}
	}
	return false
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

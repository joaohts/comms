package comms

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func fileTestSource(t *testing.T, name string, size int) (string, []byte) {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "comms-file-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	data := make([]byte, size)
	if _, err = rand.Read(data); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, name)
	if err = os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	return path, data
}

func (f *nodeIntegrationFixture) transferState(t *testing.T, id, state string) FileTransfer {
	t.Helper()
	var got FileTransfer
	nodeIntegrationEventually(t, "transfer "+id+" "+state, func() bool {
		status, data, err := f.request("GET", "/v1/files/"+id, nil)
		if err != nil || status != 200 || json.Unmarshal(data, &got) != nil {
			return false
		}
		if got.State == "failed" && state != "failed" {
			t.Fatalf("transfer failed: %s", got.Failure)
		}
		return got.State == state
	})
	return got
}

func filesOnline(t *testing.T, from *nodeIntegrationFixture, peer string) {
	t.Helper()
	nodeIntegrationEventually(t, "files agent of "+peer+" discoverable", func() bool {
		_, data, err := from.request("GET", "/v1/who", nil)
		var who []Presence
		if err != nil || json.Unmarshal(data, &who) != nil {
			return false
		}
		for _, p := range who {
			if p.PeerAlias == peer && p.Alias == FilesAlias && p.Online {
				return true
			}
		}
		return false
	})
}

func TestFileTransferBetweenNodes(t *testing.T) {
	mac, pi := newNodeIntegration(t, nil), newNodeIntegration(t, nil)
	pairNodeIntegration(t, mac, pi)
	notes, app := mac.open(t, "notes", "global", false), pi.open(t, "app", "global", true)
	mac.receiver(t, notes.Session)
	pr := pi.receiver(t, app.Session)
	filesOnline(t, mac, "pi")
	// Several pieces, with a short last one.
	path, data := fileTestSource(t, "photo one.jpg", 5*FilePiece+1234)
	to := pi.node.Store.Identity.MachineID + ":" + app.Agent.ID
	var started FileTransfer
	mac.call(t, "POST", "/v1/files", FileSendRequest{SessionID: notes.Session.ID, To: to, Path: path, Caption: "the photo"}, 202, &started)
	if started.State != "sending" || started.PiecesTotal != 6 || started.MediaType != "image/jpeg" || started.Name != "photo one.jpg" {
		t.Fatalf("unexpected start: %+v", started)
	}
	// Chat sent while the file moves is not held behind its pieces.
	chat := mac.send(t, notes.Session.ID, to, "chat during transfer", "chat_during_transfer")
	first := pr.next(t)
	if first.ID != chat.ID || first.File != nil {
		t.Fatalf("chat was not delivered ahead of the file: %+v", first)
	}
	pr.handoff(t, first, "handed_off")
	got := pr.next(t)
	if got.Body != "the photo" || got.File == nil || got.SenderAgent != notes.Agent.ID || got.SenderMachine != mac.node.Store.Identity.MachineID {
		t.Fatalf("unexpected file message: %+v", got)
	}
	f := *got.File
	if f.TransferID != started.ID || f.Name != "photo one.jpg" || f.Size != int64(len(data)) || f.MediaType != "image/jpeg" || f.SHA256 != started.SHA256 {
		t.Fatalf("unexpected file info: %+v", f)
	}
	if want := filepath.Join(pi.cfg.DataDir, "files", started.ID, "photo one.jpg"); f.Path != want {
		t.Fatalf("file stored at %q, want %q", f.Path, want)
	}
	stored, err := os.ReadFile(f.Path)
	if err != nil || !bytes.Equal(stored, data) {
		t.Fatalf("stored file differs from the original (err=%v)", err)
	}
	if info, _ := os.Stat(f.Path); info.Mode().Perm() != 0600 {
		t.Fatalf("stored file is not owner-only: %v", info.Mode())
	}
	if body := got.AgentBody(); !strings.HasPrefix(body, "the photo\n[file \"photo one.jpg\", ") || !strings.Contains(body, f.Path) {
		t.Fatalf("agent text lacks the file line: %q", body)
	}
	waiting := mac.transferState(t, started.ID, "sending")
	if waiting.Stage != "message" || waiting.PiecesSent != 6 || waiting.MessageID != got.ID {
		t.Fatalf("unexpected status before handoff: %+v", waiting)
	}
	pr.handoff(t, got, "handed_off")
	done := mac.transferState(t, started.ID, "delivered")
	if done.MessageState != "handed_off" || done.Failure != "" {
		t.Fatalf("unexpected final status: %+v", done)
	}
	// The pieces leave no content behind on either machine.
	for _, node := range []*nodeIntegrationFixture{mac, pi} {
		nodeIntegrationEventually(t, "piece content pruned", func() bool {
			var kept int
			e := node.node.Store.DB.QueryRow(`SELECT count(*) FROM messages WHERE id LIKE 'ftp_%' AND kind='message' AND (body<>'' OR wire_envelope IS NOT NULL)`).Scan(&kept)
			return e == nil && kept == 0
		})
	}
	if _, e := os.Stat(filepath.Join(mac.cfg.DataDir, "files", "outgoing", started.ID)); !os.IsNotExist(e) {
		t.Fatalf("sender kept its copy: %v", e)
	}
	// History shows the file on both sides; only the receiver has a path.
	var page HistoryPage
	pi.call(t, "GET", "/v1/messages?agent_id="+app.Agent.ID, nil, 200, &page)
	var seen bool
	for _, m := range page.Messages {
		if m.ID == got.ID {
			seen = m.File != nil && m.File.Path == f.Path
		}
	}
	if !seen {
		t.Fatal("receiver history lacks the file")
	}
	var sent Message
	mac.call(t, "GET", "/v1/messages/"+got.ID, nil, 200, &sent)
	if sent.File == nil || sent.File.Path != "" || sent.File.TransferID != started.ID {
		t.Fatalf("sender record: %+v", sent.File)
	}
}

func TestFileTransferEmptyFileAndUnattachedRecipient(t *testing.T) {
	mac, pi := newNodeIntegration(t, nil), newNodeIntegration(t, nil)
	pairNodeIntegration(t, mac, pi)
	notes, app := mac.open(t, "notes", "global", false), pi.open(t, "app", "global", true)
	filesOnline(t, mac, "pi")
	path, _ := fileTestSource(t, "empty.txt", 0)
	to := pi.node.Store.Identity.MachineID + ":" + app.Agent.ID
	var started FileTransfer
	mac.call(t, "POST", "/v1/files", FileSendRequest{SessionID: notes.Session.ID, To: to, Path: path}, 202, &started)
	// The recipient is not attached: the file waits with its message.
	nodeIntegrationEventually(t, "file waits in the inbox", func() bool {
		var got FileTransfer
		_, data, err := mac.request("GET", "/v1/files/"+started.ID, nil)
		return err == nil && json.Unmarshal(data, &got) == nil && got.State == "sending" && got.Stage == "message" && got.MessageState == "received"
	})
	pr := pi.receiver(t, app.Session)
	got := pr.next(t)
	if got.Body != "" || got.File == nil || got.File.Size != 0 || got.AgentBody() != FileLine(*got.File) {
		t.Fatalf("unexpected message: %+v", got)
	}
	pr.handoff(t, got, "handed_off")
	mac.transferState(t, started.ID, "delivered")
}

func TestFileTransferSameMachine(t *testing.T) {
	node := newNodeIntegration(t, nil)
	a, b := node.open(t, "sender", "local", false), node.open(t, "reader", "local", false)
	br := node.receiver(t, b.Session)
	path, data := fileTestSource(t, "notes.md", 3000)
	var started FileTransfer
	node.call(t, "POST", "/v1/files", FileSendRequest{SessionID: a.Session.ID, To: "reader", Path: path, Caption: "read this", MediaType: "text/markdown"}, 202, &started)
	if started.Stage != "message" || started.MessageID == "" {
		t.Fatalf("unexpected start: %+v", started)
	}
	got := br.next(t)
	if got.ID != started.MessageID || got.Body != "read this" || got.File == nil || got.File.MediaType != "text/markdown" {
		t.Fatalf("unexpected message: %+v", got)
	}
	// The recipient gets its own copy, so the sender may delete the original.
	if got.File.Path == path {
		t.Fatal("recipient was pointed at the sender's original")
	}
	os.Remove(path)
	if stored, err := os.ReadFile(got.File.Path); err != nil || !bytes.Equal(stored, data) {
		t.Fatalf("copy differs (err=%v)", err)
	}
	br.handoff(t, got, "handed_off")
	node.transferState(t, started.ID, "delivered")
}

func TestFileTransferRefusals(t *testing.T) {
	mac, pi := newNodeIntegration(t, nil), newNodeIntegration(t, nil)
	pairNodeIntegration(t, mac, pi)
	notes, app := mac.open(t, "notes", "global", false), pi.open(t, "app", "global", true)
	local := mac.open(t, "private", "local", false)
	filesOnline(t, mac, "pi")
	to := pi.node.Store.Identity.MachineID + ":" + app.Agent.ID
	path, _ := fileTestSource(t, "a.bin", 10)
	refused := func(q FileSendRequest, status int, code string) {
		t.Helper()
		got, data, err := mac.request("POST", "/v1/files", q)
		var api APIError
		if err != nil || got != status || json.Unmarshal(data, &api) != nil || api.Code != code {
			t.Fatalf("wanted %d %s, got %d %s (%v)", status, code, got, data, err)
		}
	}
	refused(FileSendRequest{SessionID: notes.Session.ID, To: to, Path: "relative.bin"}, 400, "unreadable")
	refused(FileSendRequest{SessionID: notes.Session.ID, To: to, Path: filepath.Dir(path)}, 400, "unreadable")
	refused(FileSendRequest{SessionID: notes.Session.ID, To: to, Path: path + ".missing"}, 400, "unreadable")
	refused(FileSendRequest{SessionID: "s_none", To: to, Path: path}, 403, "no_attachment")
	refused(FileSendRequest{SessionID: local.Session.ID, To: to, Path: path}, 403, "local_only")
	refused(FileSendRequest{SessionID: notes.Session.ID, Path: path}, 400, "missing_recipient")
	big := filepath.Join(filepath.Dir(path), "big.bin")
	if f, err := os.Create(big); err != nil || f.Truncate(MaxFile+1) != nil || f.Close() != nil {
		t.Fatal("cannot create the oversized file")
	}
	refused(FileSendRequest{SessionID: notes.Session.ID, To: to, Path: big}, 413, "too_large")
	// A recipient agent the receiving node does not know.
	var started FileTransfer
	mac.call(t, "POST", "/v1/files", FileSendRequest{SessionID: notes.Session.ID, To: pi.node.Store.Identity.MachineID + ":a_" + strings.Repeat("0", 32), Path: path}, 202, &started)
	if failed := mac.transferState(t, started.ID, "failed"); failed.Failure != "agent_ended" {
		t.Fatalf("unexpected failure: %+v", failed)
	}
	if entries, _ := os.ReadDir(filepath.Join(pi.cfg.DataDir, "files", "incoming")); len(entries) != 0 {
		t.Fatalf("refused transfer left partial files: %v", entries)
	}
	// The receiving machine's files agent is gone: refused before any piece.
	pi.node.dropReceiver(pi.node.files.filesSession().AgentID)
	pi.node.cancel()
	nodeIntegrationEventually(t, "pi offline", func() bool {
		got, data, err := mac.request("POST", "/v1/files", FileSendRequest{SessionID: notes.Session.ID, To: to, Path: path})
		var api APIError
		return err == nil && got == 409 && json.Unmarshal(data, &api) == nil && api.Code == "recipient_offline"
	})
}

// A message that claims a file the node never assembled is refused, so a peer
// cannot point an agent at a path of its choosing.
func TestFileMessageWithoutTransferIsUndeliverable(t *testing.T) {
	mac, pi := newNodeIntegration(t, nil), newNodeIntegration(t, nil)
	pairNodeIntegration(t, mac, pi)
	notes, app := mac.open(t, "notes", "global", false), pi.open(t, "app", "global", true)
	pr := pi.receiver(t, app.Session)
	to := pi.node.Store.Identity.MachineID + ":" + app.Agent.ID
	info := FileInfo{TransferID: "ft_" + strings.Repeat("a", 32), Name: "x.txt", Size: 3, SHA256: strings.Repeat("b", 64)}
	m, err := mac.node.sendAs(context.Background(), notes.Agent.ID, true, SendRequest{To: to, Body: "look"}, &info)
	if err != nil {
		t.Fatal(err)
	}
	if got := mac.waitState(t, mac.node.Store.Identity.MachineID, m.ID, "undeliverable"); got.Failure != "file_missing" {
		t.Fatalf("unexpected failure: %+v", got)
	}
	pr.empty(t)
	bad := info
	bad.Path = "/etc/passwd"
	if validFileInfo(&bad) {
		t.Fatal("a file reference must not carry a path")
	}
}

func TestFileNamesAndPieces(t *testing.T) {
	for in, want := range map[string]string{
		"photo.jpg": "photo.jpg", "../../etc/passwd": "passwd", `C:\Users\x\a.txt`: "a.txt", "..": "file", "": "file", "a\x00b\n.txt": "ab.txt",
		"/abs/dir/": "file", strings.Repeat("é", 300): strings.Repeat("é", 100),
	} {
		if got := cleanFileName(in); got != want {
			t.Errorf("cleanFileName(%q) = %q, want %q", in, got, want)
		}
	}
	for size, want := range map[int64]int{0: 0, 1: 1, FilePiece: 1, FilePiece + 1: 2, MaxFile: 437} {
		if got := filePieces(size); got != want {
			t.Errorf("filePieces(%d) = %d, want %d", size, got, want)
		}
	}
	// A full piece fits in one message body.
	body := marshal(fileWire{Type: filePart, V: 1, Transfer: "ft_" + strings.Repeat("f", 32), Seq: 99999, Data: bytes.Repeat([]byte{0xff}, FilePiece)})
	if len(body) > MaxBody {
		t.Fatalf("a piece is %d bytes, over the %d-byte body limit", len(body), MaxBody)
	}
}

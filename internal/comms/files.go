package comms

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"mime"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"
)

// File transfer moves one file between nodes as a run of ordinary encrypted
// messages, so the broker is unchanged. The pieces travel between the built-in
// `files` agents of the two machines: forwarding is strictly ordered per
// recipient agent, so pieces addressed to the real recipient would hold its
// chat behind them. Once the receiving node has assembled and verified the
// file, the sender posts one ordinary message to the real recipient that
// carries the caption and a reference to the file. See docs/FILES.md.

// FilesAlias is the persistent global agent that carries file pieces.
const FilesAlias = "files"

const (
	// MaxFile is the largest file a transfer accepts.
	MaxFile = 20 << 20
	// FilePiece is the file bytes one piece carries: base64 of it plus the
	// JSON wrapper stays under MaxBody.
	FilePiece = 48000
	// FilePieceTTL is the lifetime of an offer, a piece and a result.
	FilePieceTTL = 10 * time.Minute
	// FileDeadline bounds a whole transfer up to the assembled file.
	FileDeadline = 15 * time.Minute
	// FileRetention is how long a received file stays on disk after its
	// message was handed to the recipient (or after assembly, if the message
	// never arrives).
	FileRetention = 24 * time.Hour

	fileWindow      = 8 // pieces not yet acknowledged by the receiving node
	fileMaxOutgoing = 4
	fileMaxIncoming = 8
	fileOutRowKeep  = 7 * 24 * time.Hour
)

const (
	fileOffer = "file.offer"
	filePart  = "file.piece"
	fileReady = "file.ready"
)

var transferIDPattern = regexp.MustCompile(`^ft_[0-9a-f]{32}$`)
var sha256Pattern = regexp.MustCompile(`^[0-9a-f]{64}$`)

// FileInfo describes a file attached to a message. Path is local to the
// receiving machine and never travels: the receiving node fills it in.
type FileInfo struct {
	TransferID string `json:"transfer_id"`
	Name       string `json:"name"`
	Size       int64  `json:"size"`
	MediaType  string `json:"media_type,omitempty"`
	SHA256     string `json:"sha256"`
	Path       string `json:"path,omitempty"`
}

func validFileInfo(f *FileInfo) bool {
	return transferIDPattern.MatchString(f.TransferID) && f.Name != "" && f.Name == cleanFileName(f.Name) && f.Size >= 0 && f.Size <= MaxFile &&
		len(f.MediaType) <= 127 && sha256Pattern.MatchString(f.SHA256) && f.Path == ""
}

// FileSendRequest is the body of POST /v1/files.
type FileSendRequest struct {
	SessionID string `json:"session_id"`
	To        string `json:"to"`
	Path      string `json:"path"`
	Caption   string `json:"caption,omitempty"`
	Name      string `json:"name,omitempty"`
	MediaType string `json:"media_type,omitempty"`
	// Window overrides how many pieces may be unacknowledged at once (1–16;
	// 0 = the default). It exists to tune transfers, not for ordinary use.
	Window int `json:"window,omitempty"`
}

// FileTransfer is a transfer's status: the reply of POST /v1/files and
// GET /v1/files/{id}, and the `transfer` of a `file` stream event.
type FileTransfer struct {
	ID               string `json:"id"`
	SenderMachine    string `json:"sender_machine_id"`
	SenderAgent      string `json:"sender_agent_id"`
	RecipientMachine string `json:"recipient_machine_id"`
	RecipientAgent   string `json:"recipient_agent_id"`
	Name             string `json:"name"`
	Size             int64  `json:"size"`
	MediaType        string `json:"media_type,omitempty"`
	SHA256           string `json:"sha256"`
	// State is sending, delivered or failed. Delivered means the receiving
	// node verified the file and handed its message to the recipient agent.
	State   string `json:"state"`
	Failure string `json:"failure_code,omitempty"`
	// Stage is "pieces" while the file is moving and "message" once the
	// receiving node has it and the message to the recipient is on its way.
	Stage       string `json:"stage"`
	PiecesSent  int    `json:"pieces_sent"`
	PiecesTotal int    `json:"pieces_total"`
	MessageID   string `json:"message_id,omitempty"`
	// MessageState is the state of that message (queued, forwarded, received,
	// handed_off…): "received" with State sending means the file waits in the
	// inbox of a recipient that is not attached.
	MessageState string `json:"message_state,omitempty"`
	CreatedAt    int64  `json:"created_at"`
	UpdatedAt    int64  `json:"updated_at"`

	direction string // out, in, local
	path      string // in/local: the stored file
}

func (t FileTransfer) info() FileInfo {
	return FileInfo{TransferID: t.ID, Name: t.Name, Size: t.Size, MediaType: t.MediaType, SHA256: t.SHA256}
}

// fileWire is the body of a message between two `files` agents.
type fileWire struct {
	Type      string `json:"type"`
	V         int    `json:"v"`
	Transfer  string `json:"transfer"`
	Seq       int    `json:"seq,omitempty"`
	Data      []byte `json:"data,omitempty"`
	Name      string `json:"name,omitempty"`
	Size      int64  `json:"size,omitempty"`
	MediaType string `json:"media_type,omitempty"`
	SHA256    string `json:"sha256,omitempty"`
	Pieces    int    `json:"pieces,omitempty"`
	From      string `json:"from,omitempty"` // sending agent id
	To        string `json:"to,omitempty"`   // recipient agent id
	OK        bool   `json:"ok,omitempty"`
	Failure   string `json:"failure,omitempty"`
}

func filePieces(size int64) int { return int((size + FilePiece - 1) / FilePiece) }

// cleanFileName reduces a peer- or caller-supplied name to one safe path
// element.
func cleanFileName(name string) string {
	name = strings.ReplaceAll(name, "\\", "/")
	if i := strings.LastIndex(name, "/"); i >= 0 {
		name = name[i+1:]
	}
	var b strings.Builder
	for _, r := range name {
		if r == utf8.RuneError || unicode.IsControl(r) || r == ':' {
			continue
		}
		if b.Len()+utf8.RuneLen(r) > 200 {
			break
		}
		b.WriteRune(r)
	}
	name = strings.TrimSpace(b.String())
	if strings.Trim(name, ".") == "" {
		return "file"
	}
	return name
}

// FileLine is the one-line description of an attached file that agents read
// after the caption.
func FileLine(f FileInfo) string {
	kind := f.MediaType
	if kind == "" {
		kind = "unknown type"
	}
	name, _ := json.Marshal(f.Name)
	line := fmt.Sprintf("[file %s, %d bytes, %s, sha256 %s", name, f.Size, kind, f.SHA256)
	if f.Path != "" {
		path, _ := json.Marshal(f.Path)
		line += ", saved at " + string(path)
	}
	return line + "]"
}

// AgentBody is the text an agent reads for a message: its body, followed by
// the description of the attached file when there is one.
func (m Message) AgentBody() string {
	if m.File == nil {
		return m.Body
	}
	if m.Body == "" {
		return FileLine(*m.File)
	}
	return m.Body + "\n" + FileLine(*m.File)
}

// ---- store ----

const fileSchema = `
CREATE TABLE IF NOT EXISTS file_transfers(sender_machine_id TEXT NOT NULL,id TEXT NOT NULL,sender_agent_id TEXT NOT NULL,recipient_machine_id TEXT NOT NULL,recipient_agent_id TEXT NOT NULL,direction TEXT NOT NULL CHECK(direction IN('out','in','local')),name TEXT NOT NULL,size INTEGER NOT NULL,media_type TEXT NOT NULL DEFAULT '',sha256 TEXT NOT NULL,path TEXT NOT NULL DEFAULT '',pieces INTEGER NOT NULL,pieces_done INTEGER NOT NULL DEFAULT 0,state TEXT NOT NULL,failure_code TEXT NOT NULL DEFAULT '',message_id TEXT NOT NULL DEFAULT '',created_at INTEGER NOT NULL,updated_at INTEGER NOT NULL,PRIMARY KEY(sender_machine_id,id));
CREATE INDEX IF NOT EXISTS file_transfer_message ON file_transfers(sender_machine_id,message_id) WHERE message_id<>'';
`

const fileCols = `sender_machine_id,id,sender_agent_id,recipient_machine_id,recipient_agent_id,direction,name,size,media_type,sha256,path,pieces,pieces_done,state,failure_code,message_id,created_at,updated_at`

func scanTransfer(r scanner) (FileTransfer, error) {
	var t FileTransfer
	e := r.Scan(&t.SenderMachine, &t.ID, &t.SenderAgent, &t.RecipientMachine, &t.RecipientAgent, &t.direction, &t.Name, &t.Size, &t.MediaType, &t.SHA256, &t.path, &t.PiecesTotal, &t.PiecesSent, &t.State, &t.Failure, &t.MessageID, &t.CreatedAt, &t.UpdatedAt)
	t.Stage = "pieces"
	if t.MessageID != "" || t.direction == "in" {
		t.Stage = "message"
	}
	return t, e
}

func (s *Store) insertTransfer(t FileTransfer) error {
	_, e := s.DB.Exec(`INSERT INTO file_transfers(`+fileCols+`) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`, t.SenderMachine, t.ID, t.SenderAgent, t.RecipientMachine, t.RecipientAgent, t.direction, t.Name, t.Size, t.MediaType, t.SHA256, t.path, t.PiecesTotal, t.PiecesSent, t.State, t.Failure, t.MessageID, t.CreatedAt, t.UpdatedAt)
	return e
}

func (s *Store) transfer(sender, id string) (FileTransfer, error) {
	return scanTransfer(s.DB.QueryRow(`SELECT `+fileCols+` FROM file_transfers WHERE sender_machine_id=? AND id=?`, sender, id))
}

// Transfer is the status of a transfer this node sent, with the state of its
// message when there is one.
func (s *Store) Transfer(id string) (FileTransfer, error) {
	t, e := scanTransfer(s.DB.QueryRow(`SELECT `+fileCols+` FROM file_transfers WHERE sender_machine_id=? AND id=? AND direction IN('out','local')`, s.Identity.MachineID, id))
	if e != nil {
		return t, e
	}
	if t.MessageID != "" {
		if m, e := s.Message(t.SenderMachine, t.MessageID); e == nil {
			t.MessageState = m.State
		}
	}
	return t, nil
}

func (s *Store) selectTransfers(tail string, args ...any) ([]FileTransfer, error) {
	r, e := s.DB.Query(`SELECT `+fileCols+` FROM file_transfers `+tail, args...)
	if e != nil {
		return nil, e
	}
	defer r.Close()
	var out []FileTransfer
	for r.Next() {
		t, e := scanTransfer(r)
		if e != nil {
			return nil, e
		}
		out = append(out, t)
	}
	return out, r.Err()
}

func (s *Store) updateTransfer(t FileTransfer) error {
	_, e := s.DB.Exec(`UPDATE file_transfers SET pieces_done=?,state=?,failure_code=?,message_id=?,updated_at=? WHERE sender_machine_id=? AND id=?`, t.PiecesSent, t.State, t.Failure, t.MessageID, Now(), t.SenderMachine, t.ID)
	return e
}

func (s *Store) deleteTransfer(t FileTransfer) error {
	_, e := s.DB.Exec(`DELETE FROM file_transfers WHERE sender_machine_id=? AND id=?`, t.SenderMachine, t.ID)
	return e
}

// attachFiles fills in Message.File for the messages that carry a file. The
// local path is included only on the machine that holds the file.
func (s *Store) attachFiles(all []Message) {
	for i := range all {
		m := &all[i]
		if m.Kind != "message" {
			continue
		}
		t, e := scanTransfer(s.DB.QueryRow(`SELECT `+fileCols+` FROM file_transfers WHERE sender_machine_id=? AND message_id=?`, m.SenderMachine, m.ID))
		if e != nil {
			continue
		}
		f := t.info()
		if t.direction != "out" && m.RecipientMachine == s.Identity.MachineID {
			f.Path = t.path
		}
		m.File = &f
	}
}

// linkIncomingFile binds an arriving file message to the transfer this node
// assembled for it. It fails when there is no such verified file.
func (s *Store) linkIncomingFile(p Payload) error {
	r, e := s.DB.Exec(`UPDATE file_transfers SET message_id=?,updated_at=? WHERE sender_machine_id=? AND id=? AND direction='in' AND state='assembled' AND message_id IN('',?) AND sender_agent_id=? AND recipient_agent_id=? AND sha256=? AND size=?`,
		p.ID, Now(), p.Sender, p.File.TransferID, p.ID, p.SenderAgent, p.RecipientAgent, p.File.SHA256, p.File.Size)
	if e != nil {
		return e
	}
	if n, _ := r.RowsAffected(); n == 0 {
		return problem(404, "file_missing", "no verified file for this message")
	}
	return nil
}

type pieceCounts struct {
	done, live int
	failure    string
}

// transferMessages counts a transfer's offer and piece messages by outcome.
func (s *Store) transferMessages(id string) (pieceCounts, error) {
	var c pieceCounts
	lo, hi := filePrefix(id), filePrefix(id)
	hi = hi[:len(hi)-1] + "`" // the character after '_'
	r, e := s.DB.Query(`SELECT state,failure_code,count(*) FROM messages WHERE sender_machine_id=? AND id>=? AND id<? GROUP BY state,failure_code`, s.Identity.MachineID, lo, hi)
	if e != nil {
		return c, e
	}
	defer r.Close()
	for r.Next() {
		var state, code string
		var n int
		if e = r.Scan(&state, &code, &n); e != nil {
			return c, e
		}
		switch state {
		case "handed_off":
			c.done += n
		case "queued", "forwarded", "received":
			c.live += n
		default:
			c.failure = code
			if c.failure == "" {
				c.failure = state
			}
		}
	}
	return c, r.Err()
}

// pruneTransferMessages drops the content of a transfer's finished offer and
// piece messages; expiry then deletes the rows.
func (s *Store) pruneTransferMessages(id string) {
	lo, hi := filePrefix(id), filePrefix(id)
	hi = hi[:len(hi)-1] + "`"
	if _, e := s.DB.Exec(`UPDATE messages SET body='',wire_envelope=NULL,pruned_at=? WHERE sender_machine_id=? AND id>=? AND id<? AND pruned_at IS NULL AND state IN('handed_off','undeliverable','expired')`, Now(), s.Identity.MachineID, lo, hi); e != nil {
		log.Printf("files prune: %v", e)
	}
}

// stripTransferMessages empties the transfer's pieces that were handed over,
// keeping the rows. The sender counts those rows many times a second, and a
// row's state sits behind its 85 KiB envelope, so without this every count
// reads the whole file sent so far.
func (s *Store) stripTransferMessages(id string) {
	lo, hi := filePrefix(id), filePrefix(id)
	hi = hi[:len(hi)-1] + "`"
	if _, e := s.DB.Exec(`UPDATE messages SET body='',wire_envelope=NULL WHERE sender_machine_id=? AND id>=? AND id<? AND wire_envelope IS NOT NULL AND state='handed_off'`, s.Identity.MachineID, lo, hi); e != nil {
		log.Printf("files strip: %v", e)
	}
}

// pruneMessage drops the content of one finished message.
func (s *Store) pruneMessage(m Message) {
	if _, e := s.DB.Exec(`UPDATE messages SET body='',wire_envelope=NULL,pruned_at=? WHERE sender_machine_id=? AND id=? AND pruned_at IS NULL AND state IN('handed_off','undeliverable','expired')`, Now(), m.SenderMachine, m.ID); e != nil {
		log.Printf("files prune: %v", e)
	}
}

func filePrefix(transfer string) string { return "ftp_" + strings.TrimPrefix(transfer, "ft_") + "_" }

// ---- bridge ----

type outgoing struct {
	t       FileTransfer
	caption string
	spool   string
	carrier string // the receiving machine's files agent id
	window  int
	ready   chan fileWire
}

type incoming struct {
	offer    fileWire
	sender   string // machine id
	agent    string // sending agent id (from the offer)
	carrier  string // the sending machine's files agent
	part     string
	f        *os.File
	got      []bool
	count    int
	deadline time.Time
}

type fileBridge struct {
	n   *Node
	dir string

	mu       sync.Mutex
	session  Session
	out      map[string]*outgoing
	in       map[string]*incoming
	rejected map[string]time.Time
	runs     sync.WaitGroup
}

func newFileBridge(n *Node) *fileBridge {
	return &fileBridge{n: n, dir: filepath.Join(n.cfg.DataDir, "files"), out: map[string]*outgoing{}, in: map[string]*incoming{}, rejected: map[string]time.Time{}}
}

func (b *fileBridge) incomingDir() string { return filepath.Join(b.dir, "incoming") }
func (b *fileBridge) outgoingDir() string { return filepath.Join(b.dir, "outgoing") }

func (n *Node) runFiles() {
	b := n.files
	defer b.runs.Wait()
	b.recover()
	for n.ctx.Err() == nil {
		if e := b.attach(); e != nil {
			log.Printf("files attach: %s", errorCode(e))
		}
		select {
		case <-n.ctx.Done():
		case <-time.After(time.Second):
		}
	}
}

// recover settles what a previous run left behind: transfers that were moving
// pieces cannot continue, and half-received files are discarded.
func (b *fileBridge) recover() {
	s := b.n.Store
	if _, e := s.DB.Exec(`UPDATE file_transfers SET state='failed',failure_code='node_restarted',updated_at=? WHERE sender_machine_id=? AND direction='out' AND state='sending' AND message_id=''`, Now(), s.Identity.MachineID); e != nil {
		log.Printf("files recover: %v", e)
	}
	for _, dir := range []string{b.incomingDir(), b.outgoingDir()} {
		os.RemoveAll(dir)
		if e := os.MkdirAll(dir, 0700); e != nil {
			log.Printf("files recover: %v", e)
		}
	}
}

// attach owns the files receiver until it is dropped or the node stops.
func (b *fileBridge) attach() error {
	n := b.n
	v, e := n.Store.OpenAgent(OpenRequest{Alias: FilesAlias, Persistent: true, Scope: "global", Harness: "service", HarnessID: "files"})
	if e != nil {
		return e
	}
	b.mu.Lock()
	b.session = v.Session
	b.mu.Unlock()
	ctx, cancel := context.WithCancel(n.ctx)
	defer cancel()
	r := &receiver{v.Session, make(chan Event, 1), ctx, cancel}
	n.mu.Lock()
	if n.closing.Load() {
		n.mu.Unlock()
		return nil
	}
	if old := n.receivers[v.Agent.ID]; old != nil {
		old.cancel()
	}
	n.receivers[v.Agent.ID] = r
	n.mu.Unlock()
	defer func() {
		n.mu.Lock()
		same := n.receivers[v.Agent.ID] == r
		if same {
			delete(n.receivers, v.Agent.ID)
		}
		n.mu.Unlock()
		if same {
			n.Store.Disconnect(v.Session.ID)
		}
		n.notify()
		n.requestSync()
		n.publish("presence")
	}()
	n.notify()
	n.requestSync()
	n.publish("presence")
	leaseTick, sweepTick, cleanTick := time.NewTicker(n.cfg.Heartbeat), time.NewTicker(min(n.cfg.Heartbeat, time.Second)), time.NewTicker(time.Minute)
	defer leaseTick.Stop()
	defer sweepTick.Stop()
	defer cleanTick.Stop()
	b.clean(time.Now())
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-leaseTick.C:
			if e = n.Store.Renew(v.Session.ID); e != nil {
				return e
			}
		case <-sweepTick.C:
			b.sweep()
		case now := <-cleanTick.C:
			b.clean(now)
		case ev := <-r.events:
			if ev.Message == nil {
				continue
			}
			m := *ev.Message
			b.handle(m)
			// A piece is applied before it is acknowledged; a malformed or
			// refused one is still consumed, never retried.
			h := Handoff{SenderMachine: m.SenderMachine, MessageID: m.ID, AttemptID: m.AttemptID, Status: "handed_off"}
			if e := n.recordHandoff(v.Session.ID, h); e != nil {
				log.Printf("files handoff: %s", errorCode(e))
			}
			n.Store.pruneMessage(m)
		}
	}
}

func (b *fileBridge) filesSession() Session {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.session
}

func (b *fileBridge) post(to, id string, v fileWire) error {
	s := b.filesSession()
	if s.ID == "" {
		return problem(503, "files_not_ready", "file transfer is not attached yet")
	}
	v.V = 1
	_, e := b.n.Send(b.n.ctx, SendRequest{SessionID: s.ID, To: to, Body: string(marshal(v)), ID: id, TTLMS: FilePieceTTL.Milliseconds()})
	return e
}

// ---- receiving ----

func (b *fileBridge) handle(m Message) {
	if m.SenderMachine == b.n.Store.Identity.MachineID {
		return
	}
	var w fileWire
	if e := json.Unmarshal([]byte(m.Body), &w); e != nil || w.V != 1 || !transferIDPattern.MatchString(w.Transfer) {
		log.Printf("files: ignored malformed message from %s", m.SenderMachine)
		return
	}
	switch w.Type {
	case fileOffer:
		if code := b.offer(m, w); code != "" {
			b.reject(m, w.Transfer, code)
		}
	case filePart:
		if code := b.piece(m, w); code != "" {
			b.reject(m, w.Transfer, code)
		}
	case fileReady:
		b.mu.Lock()
		o := b.out[w.Transfer]
		b.mu.Unlock()
		if o != nil && o.t.RecipientMachine == m.SenderMachine && o.carrier == m.SenderAgent {
			select {
			case o.ready <- w:
			default:
			}
		}
	}
}

// reject tells the sending node, once, that a transfer cannot complete here.
func (b *fileBridge) reject(m Message, transfer, code string) {
	key := m.SenderMachine + "/" + transfer
	b.mu.Lock()
	in := b.in[key]
	delete(b.in, key)
	_, told := b.rejected[key]
	b.rejected[key] = time.Now()
	b.mu.Unlock()
	if in != nil {
		in.f.Close()
		os.Remove(in.part)
	}
	if told {
		return
	}
	log.Printf("files: refused transfer from %s: %s", m.SenderMachine, code)
	if e := b.post(m.SenderMachine+":"+m.SenderAgent, "", fileWire{Type: fileReady, Transfer: transfer, Failure: code}); e != nil {
		log.Printf("files reject: %s", errorCode(e))
	}
}

func (b *fileBridge) offer(m Message, w fileWire) string {
	if w.Size < 0 || w.Size > MaxFile {
		return "too_large"
	}
	if w.Pieces != filePieces(w.Size) || !sha256Pattern.MatchString(w.SHA256) || !validWireID(w.From) || len(w.MediaType) > 127 {
		return "bad_offer"
	}
	a, e := b.n.Store.Agent(w.To)
	if e != nil || a.ID != w.To || a.RetiredAt != nil {
		return "agent_ended"
	}
	if a.Scope != "global" {
		return "local_only"
	}
	if _, e := b.n.Store.transfer(m.SenderMachine, w.Transfer); e == nil {
		return "id_conflict"
	} else if !errors.Is(e, sql.ErrNoRows) {
		return "storage_failed"
	}
	if _, e := os.Lstat(filepath.Join(b.dir, w.Transfer)); e == nil {
		return "id_conflict"
	}
	w.Name = cleanFileName(w.Name)
	key := m.SenderMachine + "/" + w.Transfer
	b.mu.Lock()
	_, dup := b.in[key]
	busy := len(b.in) >= fileMaxIncoming
	b.mu.Unlock()
	if dup {
		return ""
	}
	if busy {
		return "busy"
	}
	part := filepath.Join(b.incomingDir(), w.Transfer+".part")
	f, e := os.OpenFile(part, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if e != nil {
		return "storage_failed"
	}
	in := &incoming{offer: w, sender: m.SenderMachine, agent: w.From, carrier: m.SenderAgent, part: part, f: f, got: make([]bool, w.Pieces), deadline: time.Now().Add(FileDeadline)}
	b.mu.Lock()
	b.in[key] = in
	b.mu.Unlock()
	if w.Pieces == 0 {
		return b.assemble(key, in)
	}
	return ""
}

func (b *fileBridge) piece(m Message, w fileWire) string {
	key := m.SenderMachine + "/" + w.Transfer
	b.mu.Lock()
	in := b.in[key]
	b.mu.Unlock()
	if in == nil {
		return "unknown_transfer"
	}
	if w.Seq < 0 || w.Seq >= len(in.got) {
		return "bad_piece"
	}
	want := int64(FilePiece)
	if w.Seq == len(in.got)-1 {
		want = in.offer.Size - int64(w.Seq)*FilePiece
	}
	if int64(len(w.Data)) != want {
		return "bad_piece"
	}
	if in.got[w.Seq] {
		return ""
	}
	if _, e := in.f.WriteAt(w.Data, int64(w.Seq)*FilePiece); e != nil {
		return "storage_failed"
	}
	in.got[w.Seq] = true
	in.count++
	if in.count == len(in.got) {
		return b.assemble(key, in)
	}
	return ""
}

// assemble verifies a complete file, moves it to its place and tells the
// sending node. It returns a failure code, or "" when the file is ready.
func (b *fileBridge) assemble(key string, in *incoming) string {
	sum, size, e := hashFile(in.f)
	if ce := in.f.Close(); e == nil {
		e = ce
	}
	b.mu.Lock()
	delete(b.in, key)
	b.mu.Unlock()
	if e != nil {
		os.Remove(in.part)
		return "storage_failed"
	}
	if sum != in.offer.SHA256 || size != in.offer.Size {
		os.Remove(in.part)
		return "hash_mismatch"
	}
	dir := filepath.Join(b.dir, in.offer.Transfer)
	path := filepath.Join(dir, in.offer.Name)
	if e = os.Mkdir(dir, 0700); e == nil {
		e = os.Rename(in.part, path)
	}
	now := Now()
	t := FileTransfer{ID: in.offer.Transfer, SenderMachine: in.sender, SenderAgent: in.agent, RecipientMachine: b.n.Store.Identity.MachineID, RecipientAgent: in.offer.To,
		Name: in.offer.Name, Size: size, MediaType: in.offer.MediaType, SHA256: sum, State: "assembled", PiecesTotal: len(in.got), PiecesSent: len(in.got), CreatedAt: now, UpdatedAt: now, direction: "in", path: path}
	if e == nil {
		e = b.n.Store.insertTransfer(t)
	}
	if e != nil {
		log.Printf("files assemble: %v", e)
		os.Remove(in.part)
		os.RemoveAll(dir)
		return "storage_failed"
	}
	// The reply goes to the agent that carried the offer (the sending
	// machine's files agent), not to the agent that asked for the transfer.
	if e = b.post(in.sender+":"+in.carrier, "", fileWire{Type: fileReady, Transfer: t.ID, OK: true}); e != nil {
		log.Printf("files ready: %s", errorCode(e))
	}
	return ""
}

func hashFile(f *os.File) (string, int64, error) {
	if _, e := f.Seek(0, io.SeekStart); e != nil {
		return "", 0, e
	}
	h := sha256.New()
	n, e := io.Copy(h, f)
	return hex.EncodeToString(h.Sum(nil)), n, e
}

// ---- sending ----

// SendFile starts a transfer. Refusals known up front are returned as errors;
// afterwards the outcome is read from the transfer's status.
func (n *Node) SendFile(ctx context.Context, q FileSendRequest) (FileTransfer, error) {
	var zero FileTransfer
	b := n.files
	if q.To == "" {
		return zero, problem(400, "missing_recipient", "to is required")
	}
	if len([]byte(q.Caption)) > MaxBody || !utf8.ValidString(q.Caption) {
		return zero, problem(413, "message_too_large", "caption exceeds 64 KiB or is not UTF-8")
	}
	s, e := n.Store.Session(q.SessionID)
	if e != nil || s.EndedAt != nil {
		return zero, problem(403, "no_attachment", "sender requires a current attachment")
	}
	if !filepath.IsAbs(q.Path) {
		return zero, problem(400, "unreadable", "path must be absolute")
	}
	src, e := os.Open(q.Path)
	if e != nil {
		return zero, problem(400, "unreadable", "the node cannot read that file")
	}
	defer src.Close()
	st, e := src.Stat()
	if e != nil || !st.Mode().IsRegular() {
		return zero, problem(400, "unreadable", "path is not a regular file")
	}
	if st.Size() > MaxFile {
		return zero, problem(413, "too_large", "file exceeds 20 MB")
	}
	if q.Name == "" {
		q.Name = filepath.Base(q.Path)
	}
	q.Name = cleanFileName(q.Name)
	if q.MediaType == "" {
		q.MediaType = mime.TypeByExtension(strings.ToLower(filepath.Ext(q.Name)))
	}
	if q.Window < 0 || q.Window > 16 {
		return zero, problem(400, "bad_window", "window must be between 1 and 16")
	}
	if q.Window == 0 {
		q.Window = fileWindow
	}
	if len(q.MediaType) > 127 {
		return zero, problem(400, "bad_media_type", "media type too long")
	}
	machine, agent, e := n.resolve(ctx, q.To, s.Scope == "global")
	if e != nil {
		return zero, e
	}
	local := machine == n.Store.Identity.MachineID
	carrier := ""
	if !local {
		if s.Scope != "global" {
			return zero, problem(403, "local_only", "local attachment cannot send remotely")
		}
		b.mu.Lock()
		busy := len(b.out) >= fileMaxOutgoing
		b.mu.Unlock()
		if busy {
			return zero, problem(429, "busy", "too many transfers in progress")
		}
		var all []Presence
		if e = n.brokerRequest(ctx, "GET", "/v1/who", nil, &all); e != nil {
			return zero, problem(409, "recipient_offline", "the broker is unreachable")
		}
		found, online := false, false
		for _, p := range all {
			if p.MachineID == machine && p.Alias == FilesAlias {
				found, online, carrier = true, p.Online, p.AgentID
			}
		}
		if !found {
			return zero, problem(409, "unsupported", "recipient machine does not offer file transfer; it needs a newer comms")
		}
		if !online {
			return zero, problem(409, "recipient_offline", "recipient machine is offline")
		}
	}
	now := Now()
	t := FileTransfer{ID: NewID("ft_"), SenderMachine: n.Store.Identity.MachineID, SenderAgent: s.AgentID, RecipientMachine: machine, RecipientAgent: agent,
		Name: q.Name, MediaType: q.MediaType, State: "sending", Stage: "pieces", CreatedAt: now, UpdatedAt: now, direction: "out"}
	// The file is copied first, so what is sent is what was hashed even if
	// the original changes meanwhile.
	copyTo := filepath.Join(b.outgoingDir(), t.ID)
	if local {
		dir := filepath.Join(b.dir, t.ID)
		if e = os.Mkdir(dir, 0700); e != nil {
			return zero, e
		}
		copyTo = filepath.Join(dir, t.Name)
		t.direction, t.path = "local", copyTo
	}
	discard := func() {
		if local {
			os.RemoveAll(filepath.Dir(copyTo))
		} else {
			os.Remove(copyTo)
		}
	}
	dst, e := os.OpenFile(copyTo, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if e != nil {
		discard()
		return zero, e
	}
	h := sha256.New()
	t.Size, e = io.Copy(io.MultiWriter(dst, h), io.LimitReader(src, MaxFile+1))
	if ce := dst.Close(); e == nil {
		e = ce
	}
	if e == nil && t.Size > MaxFile {
		e = problem(413, "too_large", "file exceeds 20 MB")
	}
	if e != nil {
		discard()
		return zero, e
	}
	t.SHA256 = hex.EncodeToString(h.Sum(nil))
	t.PiecesTotal = filePieces(t.Size)
	if local {
		t.PiecesSent = t.PiecesTotal
		t.MessageID = NewID("msg_")
		t.Stage = "message"
		if e = n.Store.insertTransfer(t); e != nil {
			discard()
			return zero, e
		}
		f := t.info()
		if _, e = n.sendAs(ctx, t.SenderAgent, s.Scope == "global", SendRequest{To: machine + ":" + agent, Body: q.Caption, ID: t.MessageID}, &f); e != nil {
			n.Store.deleteTransfer(t)
			discard()
			return zero, e
		}
		return n.Store.Transfer(t.ID)
	}
	if e = n.Store.insertTransfer(t); e != nil {
		discard()
		return zero, e
	}
	o := &outgoing{t: t, caption: q.Caption, spool: copyTo, carrier: carrier, window: q.Window, ready: make(chan fileWire, 1)}
	b.mu.Lock()
	b.out[t.ID] = o
	b.mu.Unlock()
	b.runs.Add(1)
	go func() {
		defer b.runs.Done()
		b.runOutgoing(o)
	}()
	return t, nil
}

// runOutgoing moves one file: the offer, the pieces a few at a time, then the
// message to the recipient once the receiving node reports the file verified.
func (b *fileBridge) runOutgoing(o *outgoing) {
	n := b.n
	t := &o.t
	defer func() {
		b.mu.Lock()
		delete(b.out, t.ID)
		b.mu.Unlock()
		os.Remove(o.spool)
		n.Store.pruneTransferMessages(t.ID)
	}()
	fail := func(code string) {
		t.State, t.Failure = "failed", code
		if e := n.Store.updateTransfer(*t); e != nil {
			log.Printf("files: %v", e)
		}
		b.emit(*t, true)
	}
	f, e := os.Open(o.spool)
	if e != nil {
		fail("unreadable")
		return
	}
	defer f.Close()
	to := t.RecipientMachine + ":" + o.carrier
	prefix := filePrefix(t.ID)
	if e = b.post(to, prefix+"offer", fileWire{Type: fileOffer, Transfer: t.ID, Name: t.Name, Size: t.Size, MediaType: t.MediaType, SHA256: t.SHA256, Pieces: t.PiecesTotal, From: t.SenderAgent, To: t.RecipientAgent}); e != nil {
		fail(sendFailure(e))
		return
	}
	deadline := time.NewTimer(FileDeadline)
	defer deadline.Stop()
	tick := time.NewTicker(30 * time.Millisecond)
	defer tick.Stop()
	next := 0
	lastEvent := time.Time{}
	buf := make([]byte, FilePiece)
	var result *fileWire
	for result == nil {
		select {
		case <-n.ctx.Done():
			fail("node_restarted")
			return
		case <-deadline.C:
			fail("expired")
			return
		case w := <-o.ready:
			result = &w
			continue
		case <-tick.C:
		}
		c, e := n.Store.transferMessages(t.ID)
		if e != nil {
			continue
		}
		if c.failure != "" {
			fail(c.failure)
			return
		}
		// Pieces start once the offer was handed over, so none overtakes it.
		for c.done >= 1 && next < t.PiecesTotal && c.live < o.window {
			size, e := f.ReadAt(buf, int64(next)*FilePiece)
			if e != nil && e != io.EOF || size == 0 {
				fail("unreadable")
				return
			}
			if e = b.post(to, fmt.Sprintf("%sp%05d", prefix, next), fileWire{Type: filePart, Transfer: t.ID, Seq: next, Data: buf[:size]}); e != nil {
				fail(sendFailure(e))
				return
			}
			next++
			c.live++
		}
		if done := max(0, c.done-1); done != t.PiecesSent {
			t.PiecesSent = done
			n.Store.stripTransferMessages(t.ID)
			if time.Since(lastEvent) >= 250*time.Millisecond || done == t.PiecesTotal {
				lastEvent = time.Now()
				n.Store.updateTransfer(*t)
				b.emit(*t, false)
			}
		}
	}
	if !result.OK {
		code := result.Failure
		if !validWireID(code) {
			code = "refused"
		}
		fail(code)
		return
	}
	t.PiecesSent = t.PiecesTotal
	t.MessageID = NewID("msg_")
	if e = n.Store.updateTransfer(*t); e != nil {
		fail("storage_failed")
		return
	}
	info := t.info()
	if _, e = n.sendAs(n.ctx, t.SenderAgent, true, SendRequest{To: t.RecipientMachine + ":" + t.RecipientAgent, Body: o.caption, ID: t.MessageID}, &info); e != nil {
		t.MessageID = ""
		fail(sendFailure(e))
		return
	}
	t.Stage = "message"
	b.emit(*t, true)
}

func sendFailure(e error) string {
	if code := errorCode(e); code != "internal_error" {
		return code
	}
	return "send_failed"
}

// sweep settles transfers whose message reached an outcome.
func (b *fileBridge) sweep() {
	s := b.n.Store
	all, e := s.selectTransfers(`WHERE sender_machine_id=? AND direction IN('out','local') AND state='sending' AND message_id<>''`, s.Identity.MachineID)
	if e != nil {
		return
	}
	for _, t := range all {
		m, e := s.Message(t.SenderMachine, t.MessageID)
		switch {
		case errors.Is(e, sql.ErrNoRows):
			b.mu.Lock()
			running := b.out[t.ID] != nil
			b.mu.Unlock()
			if running {
				continue // the message is about to be written
			}
			t.State, t.Failure = "failed", "message_missing"
		case e != nil:
			continue
		case m.State == "handed_off":
			t.State = "delivered"
		case m.State == "undeliverable" || m.State == "expired":
			t.State, t.Failure = "failed", m.Failure
			if t.Failure == "" {
				t.Failure = m.State
			}
		default:
			continue
		}
		if e = s.updateTransfer(t); e != nil {
			continue
		}
		t.MessageState = m.State
		b.emit(t, true)
	}
}

// emit puts a transfer's status on its sender's stream. Progress is dropped
// when the receiver is busy; a change of stage or outcome waits briefly.
func (b *fileBridge) emit(t FileTransfer, must bool) {
	n := b.n
	n.mu.Lock()
	r := n.receivers[t.SenderAgent]
	n.mu.Unlock()
	n.publish("files")
	if r == nil || r.ctx.Err() != nil {
		return
	}
	ev := Event{Type: "file", Transfer: &t}
	select {
	case r.events <- ev:
		return
	default:
	}
	if !must {
		return
	}
	b.runs.Add(1)
	go func() {
		defer b.runs.Done()
		select {
		case r.events <- ev:
		case <-r.ctx.Done():
		case <-n.ctx.Done():
		case <-time.After(5 * time.Second):
		}
	}()
}

// clean deletes received files past their time, abandoned partial files and
// old sender records.
func (b *fileBridge) clean(now time.Time) {
	s := b.n.Store
	b.mu.Lock()
	for key, in := range b.in {
		if now.After(in.deadline) {
			in.f.Close()
			os.Remove(in.part)
			delete(b.in, key)
		}
	}
	for key, at := range b.rejected {
		if now.Sub(at) > FileDeadline {
			delete(b.rejected, key)
		}
	}
	b.mu.Unlock()
	old := now.Add(-FileRetention).UnixMilli()
	held, e := s.selectTransfers(`WHERE direction IN('in','local')`)
	if e != nil {
		return
	}
	for _, t := range held {
		drop := false
		if t.MessageID == "" {
			drop = t.UpdatedAt < old
		} else if m, e := s.Message(t.SenderMachine, t.MessageID); errors.Is(e, sql.ErrNoRows) {
			drop = true
		} else if e == nil {
			drop = m.State == "undeliverable" || m.State == "expired" || (m.State == "handed_off" && m.HandedOffAt != nil && *m.HandedOffAt < old)
		}
		if !drop {
			continue
		}
		if dir := filepath.Join(b.dir, t.ID); t.path != "" && filepath.Dir(t.path) == dir {
			os.RemoveAll(dir)
		}
		if t.direction == "local" && t.State != "sending" {
			// Keep the sender's record of a finished local transfer.
			s.DB.Exec(`UPDATE file_transfers SET path='',direction='out' WHERE sender_machine_id=? AND id=?`, t.SenderMachine, t.ID)
			continue
		}
		s.deleteTransfer(t)
	}
	s.DB.Exec(`DELETE FROM file_transfers WHERE direction='out' AND state<>'sending' AND updated_at<?`, now.Add(-fileOutRowKeep).UnixMilli())
}

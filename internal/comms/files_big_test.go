package comms

import (
	"testing"
	"time"
)

// The largest file a transfer accepts goes through whole.
func TestFileTransferLargestFile(t *testing.T) {
	if testing.Short() {
		t.Skip("moves 20 MB between two nodes")
	}
	mac, pi := newNodeIntegration(t, nil), newNodeIntegration(t, nil)
	pairNodeIntegration(t, mac, pi)
	notes, app := mac.open(t, "notes", "global", false), pi.open(t, "app", "global", true)
	pr := pi.receiver(t, app.Session)
	filesOnline(t, mac, "pi")
	path, _ := fileTestSource(t, "big.bin", MaxFile)
	var started FileTransfer
	begin := time.Now()
	mac.call(t, "POST", "/v1/files", FileSendRequest{SessionID: notes.Session.ID, To: pi.node.Store.Identity.MachineID + ":" + app.Agent.ID, Path: path}, 202, &started)
	deadline := time.After(2 * time.Minute)
	select {
	case got := <-pr.messages:
		if got.File == nil || got.File.Size != MaxFile || got.File.SHA256 != started.SHA256 {
			t.Fatalf("unexpected message: %+v", got)
		}
		pr.handoff(t, got, "handed_off")
	case <-deadline:
		var status FileTransfer
		mac.call(t, "GET", "/v1/files/"+started.ID, nil, 200, &status)
		t.Fatalf("20 MB did not arrive in two minutes: %+v", status)
	}
	mac.transferState(t, started.ID, "delivered")
	t.Logf("20 MB in %d pieces took %s on one machine", started.PiecesTotal, time.Since(begin).Round(10*time.Millisecond))
}

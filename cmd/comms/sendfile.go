package main

import (
	"context"
	"fmt"
	"net/url"
	"path/filepath"
	"time"

	"github.com/joaohts/comms/internal/client"
	"github.com/joaohts/comms/internal/comms"
)

// sendFile starts a transfer and, unless told not to, follows it until it has
// an outcome or the file sits in the recipient's inbox.
func (a *app) sendFile(ctx context.Context, sessionID string, q comms.FileSendRequest, wait time.Duration) (comms.FileTransfer, error) {
	var t comms.FileTransfer
	path, err := filepath.Abs(q.Path)
	if err != nil {
		return t, err
	}
	q.Path, q.SessionID = path, sessionID
	if err = a.c.Do(ctx, "POST", "/v1/files", q, &t); err != nil {
		return t, err
	}
	// "received" is also the moment between the file reaching the other machine
	// and its agent taking the message, so it only ends the wait once it lasts.
	deadline := time.Now().Add(wait)
	var received time.Time
	for t.State == "sending" && time.Now().Before(deadline) {
		if t.MessageState != "received" {
			received = time.Time{}
		} else if received.IsZero() {
			received = time.Now()
		} else if time.Since(received) > receivedGrace {
			break
		}
		if err = pause(ctx, 200*time.Millisecond); err != nil {
			return t, err
		}
		if err = a.c.Do(ctx, "GET", "/v1/files/"+url.PathEscape(t.ID), nil, &t); err != nil {
			return t, err
		}
	}
	return t, nil
}

// receivedGrace is how long a file may sit on the recipient's machine before
// send-file stops waiting for the agent to take it.
var receivedGrace = 5 * time.Second

func compactTransfer(t comms.FileTransfer) map[string]any {
	out := map[string]any{"id": t.ID, "state": t.State, "stage": t.Stage, "pieces_sent": t.PiecesSent, "pieces_total": t.PiecesTotal}
	if t.Failure != "" {
		out["failure_code"] = t.Failure
	}
	if t.MessageID != "" {
		out["message_id"] = t.MessageID
	}
	if t.MessageState != "" {
		out["message_state"] = t.MessageState
	}
	return out
}

func (a *app) sendFileCommand(ctx context.Context, args []string) error {
	f := flags("send-file")
	to := f.String("to", "", "")
	from := f.String("from", "", "")
	caption := f.String("caption", "", "")
	name := f.String("name", "", "")
	media := f.String("media-type", "", "")
	wait := f.Duration("wait", 2*time.Minute, "")
	window := f.Int("window", 0, "")
	if err := parse(f, args); err != nil {
		return err
	}
	if *to == "" || f.NArg() != 1 {
		return usageError("usage: comms send-file --to ADDRESS [--caption TEXT] [--name NAME] [--media-type TYPE] [--wait DURATION] PATH")
	}
	s, err := a.session(ctx, *from)
	if err != nil {
		return err
	}
	t, err := a.sendFile(ctx, s.ID, comms.FileSendRequest{To: *to, Path: f.Arg(0), Caption: *caption, Name: *name, MediaType: *media, Window: *window}, *wait)
	if err != nil {
		return err
	}
	if a.compactOutput {
		return a.output(compactTransfer(t))
	}
	if a.jsonOutput {
		return a.output(t)
	}
	line := t.ID + " " + t.State
	switch {
	case t.Failure != "":
		line += " " + t.Failure
	case t.State == "sending" && t.MessageState == "received":
		line += " (on the recipient's machine; the agent has not taken it yet)"
	case t.State == "sending":
		line += fmt.Sprintf(" (%d/%d pieces; comms file-status %s)", t.PiecesSent, t.PiecesTotal, t.ID)
	}
	if _, err = fmt.Fprintln(a.out, line); err != nil {
		return err
	}
	if t.State == "failed" {
		return &client.Error{Code: t.Failure, Message: "file transfer failed: " + t.Failure}
	}
	return nil
}

func (a *app) fileStatus(ctx context.Context, args []string) error {
	if len(args) != 1 {
		return usageError("usage: comms file-status TRANSFER_ID")
	}
	var t comms.FileTransfer
	if err := a.c.Do(ctx, "GET", "/v1/files/"+url.PathEscape(args[0]), nil, &t); err != nil {
		return err
	}
	if a.jsonOutput && !a.compactOutput {
		return a.output(t)
	}
	return a.output(compactTransfer(t))
}

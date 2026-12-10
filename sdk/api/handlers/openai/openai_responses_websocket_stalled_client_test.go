package openai

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// TestResponsesWebsocketTerminalCloseDoesNotHangOnStalledClient reproduces
// https://github.com/router-for-me/CLIProxyAPI/issues/8982: a downstream client
// that stops reading fills its receive window, conn.WriteMessage blocks inside
// writeResponsesWebsocketPayload while holding writeMu, and the terminal close
// must not wait behind that write without end.
func TestResponsesWebsocketTerminalCloseDoesNotHangOnStalledClient(t *testing.T) {
	const stalledFrameBytes = 1 << 20
	terminalCloseBudget := responsesWebsocketTerminalWriteWait + 5*time.Second

	serverErrCh := make(chan error, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, errUpgrade := responsesWebsocketUpgrader.Upgrade(w, r, nil)
		if errUpgrade != nil {
			serverErrCh <- errUpgrade
			return
		}
		writer := newResponsesWebsocketWriter(conn)

		var framesWritten atomic.Int64
		dataWriteErrCh := make(chan error, 1)
		go func() {
			payload := stalledResponsesWebsocketFrame(stalledFrameBytes)
			for {
				if errWrite := writeResponsesWebsocketPayload(writer, nil, payload, time.Now()); errWrite != nil {
					dataWriteErrCh <- errWrite
					return
				}
				framesWritten.Add(1)
			}
		}()

		if !waitForStalledResponsesWebsocketWrite(&framesWritten, 500*time.Millisecond, 20*time.Second) {
			serverErrCh <- errors.New("data writes never stalled on the unread client connection")
			return
		}
		select {
		case errWrite := <-dataWriteErrCh:
			serverErrCh <- fmt.Errorf("data writer exited before stalling: %v", errWrite)
			return
		default:
		}

		closeDoneCh := make(chan error, 1)
		go func() {
			_, errClose := writer.closeWithPayloadAndCloseFrame([]byte(issue8663OverloadWSFrame), websocket.CloseTryAgainLater, "overloaded")
			closeDoneCh <- errClose
		}()
		select {
		case <-closeDoneCh:
		case <-time.After(terminalCloseBudget):
			serverErrCh <- fmt.Errorf("terminal close blocked behind the stalled data write for more than %s", terminalCloseBudget)
			return
		}

		select {
		case <-dataWriteErrCh:
		case <-time.After(5 * time.Second):
			serverErrCh <- errors.New("stalled data write never unblocked after terminal close")
			return
		}
		serverErrCh <- nil
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	// The client completes the handshake and then never reads, so the frames
	// written by the server fill the socket buffers and stall the data writer.
	conn, resp, errDial := websocket.DefaultDialer.Dial(wsURL, nil)
	if resp != nil && resp.Body != nil {
		defer func() {
			if errClose := resp.Body.Close(); errClose != nil {
				t.Logf("close handshake response body: %v", errClose)
			}
		}()
	}
	if errDial != nil {
		t.Fatalf("dial websocket: %v", errDial)
	}
	defer func() {
		if errClose := conn.Close(); errClose != nil {
			t.Logf("close client websocket: %v", errClose)
		}
	}()

	select {
	case errServer := <-serverErrCh:
		if errServer != nil {
			t.Fatalf("server error: %v", errServer)
		}
	case <-time.After(terminalCloseBudget + 30*time.Second):
		t.Fatal("server never reported a result for the stalled client session")
	}
}

// TestResponsesWebsocketLockForTerminalWriteBoundsBlockedDataWrite covers the
// same regression without relying on socket buffering: a data write that never
// releases writeMu must not hold the terminal close path forever.
func TestResponsesWebsocketLockForTerminalWriteBoundsBlockedDataWrite(t *testing.T) {
	writer := newResponsesWebsocketWriter(nil)

	writer.writeMu.Lock()
	var unlockOnce sync.Once
	unlock := func() { unlockOnce.Do(writer.writeMu.Unlock) }
	defer unlock()

	lockedCh := make(chan bool, 1)
	start := time.Now()
	go func() { lockedCh <- writer.lockForTerminalWrite() }()

	select {
	case locked := <-lockedCh:
		if locked {
			writer.writeMu.Unlock()
			t.Fatal("lockForTerminalWrite acquired writeMu while a data write held it")
		}
		if elapsed := time.Since(start); elapsed < responsesWebsocketTerminalWriteWait {
			t.Fatalf("lockForTerminalWrite gave up after %s, want at least %s", elapsed, responsesWebsocketTerminalWriteWait)
		}
	case <-time.After(responsesWebsocketTerminalWriteWait + 5*time.Second):
		t.Fatalf("lockForTerminalWrite waited more than %s for a blocked data write", responsesWebsocketTerminalWriteWait)
	}

	// Releasing the simulated data write must leave writeMu usable again.
	unlock()
	if !writer.lockForTerminalWrite() {
		t.Fatal("lockForTerminalWrite failed after the data write released writeMu")
	}
	writer.writeMu.Unlock()
}

func stalledResponsesWebsocketFrame(size int) []byte {
	return []byte(`{"type":"response.output_text.delta","delta":"` + strings.Repeat("x", size) + `"}`)
}

// waitForStalledResponsesWebsocketWrite reports whether the frame counter stops
// advancing for stallFor, which means conn.WriteMessage is blocked on the
// unread client connection.
func waitForStalledResponsesWebsocketWrite(framesWritten *atomic.Int64, stallFor, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	lastFrames := framesWritten.Load()
	lastProgress := time.Now()
	for time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
		frames := framesWritten.Load()
		if frames != lastFrames {
			lastFrames = frames
			lastProgress = time.Now()
			continue
		}
		if lastFrames > 0 && time.Since(lastProgress) >= stallFor {
			return true
		}
	}
	return false
}

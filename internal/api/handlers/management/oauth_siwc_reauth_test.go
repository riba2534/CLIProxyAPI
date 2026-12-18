package management

import (
	"net/http"
	"os"
	"testing"

	"github.com/MoeForge/moego/json"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/auth/codex"
)

const (
	siwcSavedClientID = "oaiapp_saved"
	siwcSavedDeviceID = "e61bbe28-07ef-466d-8e5d-a344f94ab305"
)

// saveSIWCRegistration stores an issued SIWC client registration in the fixture
// credential so the next bind is a re-authorization instead of a first bind.
func saveSIWCRegistration(t *testing.T, f *siwcFixture, clientID any) {
	t.Helper()
	raw, errRead := os.ReadFile(f.path)
	if errRead != nil {
		t.Fatal(errRead)
	}
	var metadata map[string]any
	if errJSON := json.Unmarshal(raw, &metadata); errJSON != nil {
		t.Fatal(errJSON)
	}
	section, _ := metadata["siwc"].(map[string]any)
	if section == nil {
		section = map[string]any{}
	}
	section["client_id"] = clientID
	metadata["siwc"] = section
	if errWrite := codex.WriteJSONFileAtomic(f.path, metadata); errWrite != nil {
		t.Fatal(errWrite)
	}
}

func TestSIWCBindReusesIssuedClientID(t *testing.T) {
	for _, tc := range []struct {
		name, callbackClientID string
		wantSuccess            bool
	}{
		{"callback omits unchanged client", "", true},
		{"callback confirms saved client", siwcSavedClientID, true},
		{"callback changes client", "oaiapp_other", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := setupSIWCFlow(t, false)
			saveSIWCRegistration(t, f, siwcSavedClientID)
			state, flow := f.startExpectingClient(t, siwcSavedClientID)
			body := map[string]any{"state": state, "code": "issued-code"}
			if tc.callbackClientID != "" {
				body["client_id"] = tc.callbackClientID
			}
			w := siwcRequest(t, f.router, http.MethodPost, "/callback", body)
			if !tc.wantSuccess {
				if w.Code != http.StatusBadRequest {
					t.Fatalf("mismatched callback client_id accepted: %d %s", w.Code, w.Body.String())
				}
				if f.service.calls.Load() != 0 {
					t.Fatal("mismatched callback client_id exchanged tokens")
				}
				if !f.store.IsPending(state, "codex") {
					t.Fatal("mismatched callback consumed the pending session")
				}
				got, _ := f.manager.GetByID(f.auth.ID)
				if got.Metadata["use_siwc"] == true {
					t.Fatal("mismatched callback replaced the credential")
				}
				section, _ := got.Metadata["siwc"].(map[string]any)
				if section["device_id"] != siwcSavedDeviceID {
					t.Fatalf("mismatched callback changed the saved SIWC section: %#v", section)
				}
				return
			}
			if w.Code != http.StatusOK {
				t.Fatalf("callback: %d %s", w.Code, w.Body.String())
			}
			waitSIWCExchange(t, flow)
			input := <-f.service.inputs
			if input.clientID != siwcSavedClientID || input.deviceID != siwcSavedDeviceID {
				t.Fatalf("token exchange did not reuse the saved registration: %#v", input)
			}
			if status := performOAuthStatusRequest(t, f.router, state); status.Status != "ok" {
				t.Fatalf("status: %#v", status)
			}
			got, _ := f.manager.GetByID(f.auth.ID)
			section, _ := got.Metadata["siwc"].(map[string]any)
			if got.Metadata["use_siwc"] != true || section["client_id"] != siwcSavedClientID {
				t.Fatalf("re-authorization did not persist under the saved client: %#v", got.Metadata)
			}
		})
	}
}

func TestSIWCBindFirstBindStillRequiresIssuedClientID(t *testing.T) {
	f := setupSIWCFlow(t, false)
	state, _ := f.start(t)
	for _, body := range []map[string]any{
		{"state": state, "code": "issued-code"},
		{"state": state, "code": "issued-code", "client_id": codex.SIWCDynamicClientID},
	} {
		if w := siwcRequest(t, f.router, http.MethodPost, "/callback", body); w.Code != http.StatusBadRequest {
			t.Fatalf("first bind accepted callback without an issued client_id: %d %s", w.Code, w.Body.String())
		}
	}
	if f.service.calls.Load() != 0 || !f.store.IsPending(state, "codex") {
		t.Fatal("invalid first-bind callback exchanged tokens or consumed the session")
	}
}

func TestSIWCBindRejectsInvalidSavedRegistration(t *testing.T) {
	f := setupSIWCFlow(t, false)
	saveSIWCRegistration(t, f, 42)
	w := siwcRequest(t, f.router, http.MethodPost, "/bind", map[string]any{"name": f.auth.FileName})
	if w.Code != http.StatusBadRequest {
		t.Fatalf("invalid saved registration accepted: %d %s", w.Code, w.Body.String())
	}
	f.store.mu.Lock()
	defer f.store.mu.Unlock()
	if len(f.store.sessions) != 0 {
		t.Fatal("invalid saved registration created an OAuth session")
	}
}

package auth

import (
	"context"
	"net/http"
	"sync"
	"testing"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

const (
	issue9029ValidationRequiredBody = `{"error":{"code":403,"status":"PERMISSION_DENIED","message":"Verify your account to continue","details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"VALIDATION_REQUIRED","domain":"aicode.googleapis.com"}]}}`
	issue9029TOSViolationBody       = `{"error":{"code":403,"status":"PERMISSION_DENIED","message":"Terms of service violation","details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"TOS_VIOLATION","domain":"aicode.googleapis.com"}]}}`
)

// issue9029Config mirrors the reported oauth.request-scoped-errors.antigravity
// rule, matching both the VALIDATION_REQUIRED challenge and TOS_VIOLATION so a
// continue action can never fan a banned account across healthy credentials.
func issue9029Config() *internalconfig.Config {
	return &internalconfig.Config{
		OAuthRequestScopedErrors: map[string][]internalconfig.RequestScopedErrorRule{
			"antigravity": {
				{
					Status: http.StatusForbidden,
					Match:  []string{"VALIDATION_REQUIRED", "Verify your account to continue", "TOS_VIOLATION"},
					Action: RequestScopedActionContinueAndCooldown,
				},
			},
		},
	}
}

func TestIssue9029_AntigravityRequestScopedContinueFailsOverOn403ValidationRequired(t *testing.T) {
	cases := []struct {
		name      string
		body      string
		failAll   bool
		wantCalls int
		wantError bool
	}{
		{name: "validation_required_continues", body: issue9029ValidationRequiredBody, wantCalls: 2},
		{name: "validation_required_exhausts_pool", body: issue9029ValidationRequiredBody, failAll: true, wantCalls: 2, wantError: true},
		{name: "tos_violation_stays_terminal", body: issue9029TOSViolationBody, failAll: true, wantCalls: 1, wantError: true},
	}

	for _, tc := range cases {
		for _, stream := range []bool{false, true} {
			mode := "execute"
			if stream {
				mode = "stream"
			}
			t.Run(tc.name+"/"+mode, func(t *testing.T) {
				model := "claude-sonnet-4-6-issue9029-" + tc.name + "-" + mode
				authAID := "ag-9029-a-" + tc.name + "-" + mode
				authBID := "ag-9029-b-" + tc.name + "-" + mode

				var mu sync.Mutex
				var calls []string
				attemptFails := func(authID string) bool {
					mu.Lock()
					defer mu.Unlock()
					calls = append(calls, authID)
					return tc.failAll || len(calls) == 1
				}
				forbidden := &Error{HTTPStatus: http.StatusForbidden, Message: tc.body}
				exec := &issue7658CreditsExecutor{
					executeFn: func(_ context.Context, auth *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
						if attemptFails(auth.ID) {
							return cliproxyexecutor.Response{}, forbidden
						}
						return cliproxyexecutor.Response{Payload: []byte("ok-failover")}, nil
					},
					streamFn: func(_ context.Context, auth *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
						if attemptFails(auth.ID) {
							return nil, forbidden
						}
						ch := make(chan cliproxyexecutor.StreamChunk, 1)
						ch <- cliproxyexecutor.StreamChunk{Payload: []byte("ok-failover")}
						close(ch)
						return &cliproxyexecutor.StreamResult{Chunks: ch}, nil
					},
				}

				manager := NewManager(nil, &FillFirstSelector{}, nil)
				manager.SetConfig(issue9029Config())
				manager.SetRetryConfig(1, 0, 0)
				manager.RegisterExecutor(exec)

				reg := registry.GetGlobalRegistry()
				for _, id := range []string{authAID, authBID} {
					reg.RegisterClient(id, "antigravity", []*registry.ModelInfo{{ID: model}})
					cid := id
					t.Cleanup(func() { reg.UnregisterClient(cid) })
					auth := &Auth{
						ID:         id,
						Provider:   "antigravity",
						Status:     StatusActive,
						Attributes: map[string]string{"auth_kind": "oauth"},
					}
					if _, errReg := manager.Register(context.Background(), auth); errReg != nil {
						t.Fatalf("Register(%s) error = %v", id, errReg)
					}
				}

				var payload []byte
				var errRun error
				if stream {
					var res *cliproxyexecutor.StreamResult
					res, errRun = manager.ExecuteStream(context.Background(), []string{"antigravity"}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{Stream: true})
					if errRun == nil && res != nil {
						for chunk := range res.Chunks {
							if chunk.Err != nil {
								errRun = chunk.Err
								break
							}
							payload = append(payload, chunk.Payload...)
						}
					}
				} else {
					var resp cliproxyexecutor.Response
					resp, errRun = manager.Execute(context.Background(), []string{"antigravity"}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{})
					payload = resp.Payload
				}

				if tc.wantError {
					if errRun == nil {
						t.Fatalf("error = nil, want HTTP 403 without failover")
					}
					if status := statusCodeFromError(errRun); status != http.StatusForbidden {
						t.Fatalf("status = %d, want %d", status, http.StatusForbidden)
					}
				} else if errRun != nil || string(payload) != "ok-failover" {
					t.Fatalf("result = (%q, %v), want ok-failover via failover", string(payload), errRun)
				}

				mu.Lock()
				gotCalls := append([]string(nil), calls...)
				mu.Unlock()
				if len(gotCalls) != tc.wantCalls {
					t.Fatalf("calls = %v, want %d attempt(s)", gotCalls, tc.wantCalls)
				}
			})
		}
	}
}

func TestIssue9029_AntigravityTerminalPolicyStopHonorsRequestScopedContinue(t *testing.T) {
	validationErr := &Error{HTTPStatus: http.StatusForbidden, Message: issue9029ValidationRequiredBody}
	tosErr := &Error{HTTPStatus: http.StatusForbidden, Message: issue9029TOSViolationBody}

	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{name: "validation_required_without_rule", err: validationErr, want: true},
		{name: "validation_required_with_continue_rule", err: wrapRequestScopedContinueError(validationErr), want: false},
		{name: "tos_violation_without_rule", err: tosErr, want: true},
		{name: "tos_violation_with_continue_rule", err: wrapRequestScopedContinueError(tosErr), want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := isAntigravityTerminalPolicyStopError("antigravity", tc.err); got != tc.want {
				t.Fatalf("isAntigravityTerminalPolicyStopError() = %v, want %v", got, tc.want)
			}
		})
	}

	for _, tc := range []struct {
		name    string
		err     error
		action  string
		ok      bool
		credits bool
		want    bool
	}{
		{name: "validation_required_no_match", err: validationErr, want: true},
		{name: "validation_required_continue", err: validationErr, action: RequestScopedActionContinue, ok: true, want: false},
		{name: "validation_required_continue_and_cooldown", err: validationErr, action: RequestScopedActionContinueAndCooldown, ok: true, want: false},
		{name: "validation_required_stop", err: validationErr, action: RequestScopedActionStop, ok: true, want: true},
		{name: "validation_required_continue_on_credits_attempt", err: validationErr, action: RequestScopedActionContinue, ok: true, credits: true, want: true},
		{name: "tos_violation_continue_and_cooldown", err: tosErr, action: RequestScopedActionContinueAndCooldown, ok: true, want: true},
	} {
		t.Run("for_action/"+tc.name, func(t *testing.T) {
			ctx := context.Background()
			if tc.credits {
				ctx = WithAntigravityCredits(ctx)
			}
			if got := isAntigravityTerminalPolicyStopErrorForAction(ctx, "antigravity", tc.err, tc.action, tc.ok); got != tc.want {
				t.Fatalf("isAntigravityTerminalPolicyStopErrorForAction() = %v, want %v", got, tc.want)
			}
		})
	}
}

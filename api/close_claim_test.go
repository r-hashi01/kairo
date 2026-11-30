package api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// A workflow claim already waiting in its long poll is answered 503 when
// the engine closes, not left waiting for its timeout (issue 146).
func TestClosedEngineAnswersAWaitingClaim(t *testing.T) {
	e := newRegistryEngine(t)
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	waiting := make(chan struct{}, 1)
	a := &API{E: e, longPoll: func() {
		select {
		case waiting <- struct{}{}:
		default:
		}
	}}
	h := a.Handler()
	polled := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/v1/workflow-drives/claim",
			strings.NewReader(`{"owner":"o","lease_ms":1000,"timeout_ms":600000}`)))
		polled <- w
	}()
	<-waiting // the claim found nothing and waits
	e.Close()
	select {
	case w := <-polled:
		if w.Code != http.StatusServiceUnavailable {
			t.Fatalf("claim waiting when the engine closed: %d %s, want 503", w.Code, w.Body)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("a claim waiting in its long poll was left waiting after Close")
	}
}

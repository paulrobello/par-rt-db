package admin

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestV1QuiesceRoutesAndGeneration(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/admin/db/demo/quiesce" {
			t.Errorf("path = %s", r.URL.Path)
		}
		if r.Header.Get("Authorization") != "Bearer admin" {
			t.Errorf("auth = %q", r.Header.Get("Authorization"))
		}
		switch r.Method {
		case http.MethodGet:
			_, _ = w.Write([]byte(`{"quiesced":false,"generation":16}`))
		case http.MethodPost:
			_, _ = w.Write([]byte(`{"quiesced":true,"generation":17}`))
		case http.MethodDelete:
			if got := r.Header.Get("x-rtdb-quiesce-generation"); got != "17" {
				t.Errorf("generation = %q", got)
			}
			_, _ = w.Write([]byte(`{"quiesced":false,"generation":17}`))
		}
	}))
	defer srv.Close()
	c := NewAdminClient(srv.URL, "admin")
	if state, err := c.GetQuiesce(context.Background(), "demo"); err != nil || state.Generation != 16 {
		t.Fatalf("get = %#v, %v", state, err)
	}
	if state, err := c.Quiesce(context.Background(), "demo"); err != nil || state.Generation != 17 {
		t.Fatalf("quiesce = %#v, %v", state, err)
	}
	if state, err := c.Unquiesce(context.Background(), "demo", 17); err != nil || state.Generation != 17 {
		t.Fatalf("unquiesce = %#v, %v", state, err)
	}
	if _, err := c.Unquiesce(context.Background(), "demo", -1); err == nil {
		t.Fatal("negative generation should fail locally")
	}
}

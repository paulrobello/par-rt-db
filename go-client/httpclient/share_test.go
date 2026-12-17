package httpclient

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestV1SchemaAndShareRoutes(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/db/demo/schema" {
			if r.Header.Get("Authorization") != "Bearer machine" {
				t.Errorf("schema auth = %q", r.Header.Get("Authorization"))
			}
			_, _ = w.Write([]byte(`{"tables":{}}`))
			return
		}
		if r.URL.Path == "/api/db/demo/share-grants" {
			if r.Method != http.MethodPost {
				t.Errorf("grant method = %s", r.Method)
			}
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			if body["table"] != "docs" || body["id"] != "a" || body["blobId"] != "b" || body["ttlSeconds"] != float64(60) {
				t.Errorf("grant body = %#v", body)
			}
			_, _ = w.Write([]byte(`{"token":"grant","url":"u","expiresAt":9}`))
			return
		}
		if r.URL.Path == "/api/db/demo/share-grants/grant" {
			if r.Method != http.MethodDelete {
				t.Errorf("revoke method = %s", r.Method)
			}
			_, _ = w.Write([]byte(`{"ok":true}`))
			return
		}
		if r.URL.Path == "/share/grant" || r.URL.Path == "/share/grant/signed-url" {
			if r.Header.Get("Authorization") != "" {
				t.Error("public share route received Authorization")
			}
			if r.URL.RawQuery == "ttlSeconds=30" {
				_, _ = w.Write([]byte(`{"url":"u","expiresAt":9}`))
			} else {
				_, _ = w.Write([]byte(`{"doc":1}`))
			}
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()
	c := NewClient(srv.URL, "demo", "machine")
	if _, err := c.FetchSchema(context.Background()); err != nil {
		t.Fatal(err)
	}
	grant, err := c.MintShareGrant(context.Background(), "docs", "a", strptr("b"), int64ptr(60))
	if err != nil {
		t.Fatal(err)
	}
	if grant.Token != "grant" {
		t.Fatalf("grant = %#v", grant)
	}
	if err := c.RevokeShareGrant(context.Background(), "grant"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.ReadShare(context.Background(), "grant"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.GetShareSignedURL(context.Background(), "grant", int64ptr(30)); err != nil {
		t.Fatal(err)
	}
	if _, err := c.ReadShare(context.Background(), ".."); err == nil {
		t.Fatal("invalid token should fail locally")
	}
}

func strptr(v string) *string { return &v }
func int64ptr(v int64) *int64 { return &v }

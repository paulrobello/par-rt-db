// go-client/admin/admin_test.go
package admin

// Mirror rust-client/src/admin/tests.rs's mock pattern: each test spins an
// httptest server that asserts the on-the-wire request (route, bearer, body)
// and replies with the server's exact response shape.

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	rtdberrors "github.com/paulrobello/par-rt-db/go-client/errors"
	"github.com/paulrobello/par-rt-db/go-client/httpclient"
	"github.com/paulrobello/par-rt-db/go-client/wire"
)

const testAdminKey = "test-admin-key"

func stub(t *testing.T, handler http.HandlerFunc) *AdminClient {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	return NewAdminClient(srv.URL, testAdminKey)
}

// capture records the request and replies with a fixed status + JSON body.
type capture struct {
	t      *testing.T
	method string
	path   string
	// headers asserted when non-nil
	bearer   *string
	body     *string
	ctype    *string
	status   int
	respBody string
}

func (c *capture) handler(w http.ResponseWriter, r *http.Request) {
	if r.Method != c.method {
		c.t.Errorf("route %s: got method %s want %s", c.path, r.Method, c.method)
	}
	if r.URL.Path != c.path {
		c.t.Errorf("got path %q want %q", r.URL.Path, c.path)
	}
	if c.bearer != nil && r.Header.Get("Authorization") != "Bearer "+*c.bearer {
		c.t.Errorf("got Authorization %q want Bearer <admin key>", r.Header.Get("Authorization"))
	}
	if c.ctype != nil && r.Header.Get("Content-Type") != *c.ctype {
		c.t.Errorf("got Content-Type %q want %q", r.Header.Get("Content-Type"), *c.ctype)
	}
	if c.body != nil {
		b, _ := io.ReadAll(r.Body)
		if !bodyEqual(b, *c.body) {
			c.t.Errorf("got body %s want %s", b, *c.body)
		}
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(c.status)
	_, _ = w.Write([]byte(c.respBody))
}

// bodyEqual asserts structurally when both sides parse as JSON (Go marshals
// maps with sorted keys; rust emits declaration order — key order is not
// part of the wire contract), else as trimmed raw bytes.
func bodyEqual(got []byte, want string) bool {
	var g, w any
	gErr := json.Unmarshal(got, &g)
	wErr := json.Unmarshal([]byte(want), &w)
	if gErr == nil && wErr == nil {
		gb, gOK := json.Marshal(g)
		wb, wOK := json.Marshal(w)
		return gOK == nil && wOK == nil && bytes.Equal(gb, wb)
	}
	return strings.TrimSpace(string(got)) == strings.TrimSpace(want)
}

func wantStr(s string) *string { return &s }

func TestRedeliverDelivery(t *testing.T) {
	body := `{}`
	c := &capture{t: t, method: "POST", path: "/admin/db/app/webhooks/7/deliveries/33/redeliver", bearer: wantStr(testAdminKey), body: &body,
		status: 200, respBody: `{"id":33,"attempts":0,"status":"pending","nextAttempt":99,"lastError":null,"payload":{}}`}
	client := stub(t, c.handler)
	row, err := client.RedeliverDelivery(context.Background(), "app", 7, 33)
	if err != nil {
		t.Fatal(err)
	}
	if row.ID != 33 || row.Status != "pending" || row.Attempts != 0 {
		t.Fatalf("unexpected row: %+v", row)
	}
}

func TestRedeliverFailed(t *testing.T) {
	c := &capture{t: t, method: "POST", path: "/admin/db/app/webhooks/7/deliveries/redeliver-failed",
		status: 200, respBody: `{"deliveries":[{"id":34,"attempts":0,"status":"pending","nextAttempt":99,"lastError":null,"payload":{}}]}`}
	client := stub(t, c.handler)
	rows, err := client.RedeliverFailed(context.Background(), "app", 7)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].ID != 34 {
		t.Fatalf("unexpected rows: %+v", rows)
	}
}

func TestCreateDB(t *testing.T) {
	body := `{"name":"app"}`
	c := &capture{t: t, method: "POST", path: "/admin/create-db", bearer: wantStr(testAdminKey), body: &body,
		status: 200, respBody: `{"ok":true,"creationId":"c1"}`}
	client := stub(t, c.handler)
	id, err := client.CreateDB(context.Background(), "app")
	if err != nil || id != "c1" {
		t.Fatalf("CreateDB: id=%q err=%v", id, err)
	}
}

func TestDeleteDBIfSendsExpectedCreationID(t *testing.T) {
	body := `{"confirm":"app","expectedCreationId":"c1","name":"app"}`
	c := &capture{t: t, method: "POST", path: "/admin/delete-db", body: &body,
		status: 200, respBody: `{"ok":true}`}
	client := stub(t, c.handler)
	if err := client.DeleteDBIf(context.Background(), "app", "app", "c1"); err != nil {
		t.Fatalf("DeleteDBIf: %v", err)
	}
}

func TestDeleteDBConfirmGuard(t *testing.T) {
	body := `{"name":"app","confirm":"app"}`
	c := &capture{t: t, method: "POST", path: "/admin/delete-db", body: &body,
		status: 200, respBody: `{"ok":true}`}
	client := stub(t, c.handler)
	if err := client.DeleteDB(context.Background(), "app", "app"); err != nil {
		t.Fatalf("DeleteDB: %v", err)
	}
}

func TestMintTokenBodyAndDefaults(t *testing.T) {
	body := `{"db":"app","name":"ci"}`
	c := &capture{t: t, method: "POST", path: "/admin/mint-token", body: &body,
		status: 200, respBody: `{"tokenId":"t1","token":"sk_live_x"}`}
	client := stub(t, c.handler)
	tok, err := client.MintToken(context.Background(), "app", "ci")
	if err != nil {
		t.Fatalf("MintToken: %v", err)
	}
	if tok.TokenID != "t1" || tok.Token != "sk_live_x" {
		t.Fatalf("got %+v", tok)
	}
}

func TestMintTokenWithOptionsOmitsUnset(t *testing.T) {
	tables := []string{"projects", "items"}
	c := &capture{t: t, method: "POST", path: "/admin/mint-token",
		body:   wantStr(`{"db":"app","name":"ci","expiresAt":123,"readOnly":true,"tables":["projects","items"]}`),
		status: 200, respBody: `{"tokenId":"t2","token":"k"}`}
	client := stub(t, c.handler)
	tok, err := client.MintTokenWithOptions(context.Background(), "app", "ci", MintTokenOptions{
		ExpiresAt: ptrI64(123), ReadOnly: ptrBool(true), Tables: tables,
	})
	if err != nil {
		t.Fatalf("MintTokenWithOptions: %v", err)
	}
	if tok.TokenID != "t2" {
		t.Fatalf("got %q", tok.TokenID)
	}
}

func TestPushSchemaRouteBody(t *testing.T) {
	schema := wire.Object(map[string]wire.JSONValue{
		"tables": wire.Object(map[string]wire.JSONValue{}),
	})
	var got wire.JSONValue
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/admin/push-schema" {
			t.Errorf("got %s %s", r.Method, r.URL.Path)
		}
		var m map[string]json.RawMessage
		_ = json.NewDecoder(r.Body).Decode(&m)
		if string(m["db"]) != `"app"` {
			t.Errorf("got db %s", m["db"])
		}
		s, err := wire.UnmarshalJSON(m["schema"])
		if err != nil {
			t.Fatalf("decode schema: %v", err)
		}
		got = s
		w.WriteHeader(200)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()
	client := NewAdminClient(srv.URL, testAdminKey)
	if err := client.PushSchema(context.Background(), "app", schema); err != nil {
		t.Fatalf("PushSchema: %v", err)
	}
	if !jsonEqual(got, schema) {
		t.Fatalf("schema payload drifted: %v vs %v", got, schema)
	}
}

func jsonEqual(a, b wire.JSONValue) bool {
	ab, _ := json.Marshal(a)
	bb, _ := json.Marshal(b)
	return bytes.Equal(ab, bb)
}

func ptrI64(v int64) *int64   { return &v }
func ptrBool(v bool) *bool    { return &v }
func ptrStr(v string) *string { return &v }

func TestGetSchemaDecodes(t *testing.T) {
	c := &capture{t: t, method: "GET", path: "/admin/dbs/app/schema",
		status: 200, respBody: `{"tables":{"t":{"columns":{"a":{"type":"string"}}}}}`}
	client := stub(t, c.handler)
	s, err := client.GetSchema(context.Background(), "app")
	if err != nil {
		t.Fatalf("GetSchema: %v", err)
	}
	m, ok := s.(wire.Object)
	if !ok || len(m["tables"].(wire.Object)) != 1 {
		t.Fatalf("got %v", s)
	}
}

func TestGetJSONSchemaDecodes(t *testing.T) {
	c := &capture{t: t, method: "GET", path: "/admin/db/app/schema/json-schema",
		status: 200, respBody: `{"$schema":"https://json-schema.org/draft/2020-12/schema","$defs":{"t":{"type":"object"}}}`}
	client := stub(t, c.handler)
	s, err := client.GetJSONSchema(context.Background(), "app")
	if err != nil {
		t.Fatalf("GetJSONSchema: %v", err)
	}
	m, ok := s.(wire.Object)
	if !ok || len(m["$defs"].(wire.Object)) != 1 {
		t.Fatalf("got %v", s)
	}
}

func TestDBStatsUnknownFieldRejected(t *testing.T) {
	c := &capture{t: t, method: "GET", path: "/admin/dbs/app/stats",
		status: 200, respBody: `{"tables":[],"totalSizeBytes":1,"bogus":2}`}
	client := stub(t, c.handler)
	if _, err := client.DBStats(context.Background(), "app"); err == nil {
		t.Fatal("want unknown-field rejection, got nil error")
	}
}

func TestAdminQueryIncludeDeleted(t *testing.T) {
	// nil includeDeleted omits the key entirely.
	c := &capture{t: t, method: "POST", path: "/admin/db/app/query",
		body:   wantStr(`{"query":{"table":"t","count":true},"includeDeleted":true}`),
		status: 200, respBody: `{"result":5}`}
	client := stub(t, c.handler)
	q := wire.Query{Table: "t", Count: true}
	res, err := client.AdminQuery(context.Background(), "app", q, ptrBool(true))
	if err != nil {
		t.Fatalf("AdminQuery: %v", err)
	}
	if n, ok := res.(wire.Number); !ok || string(n) != "5" {
		t.Fatalf("got %v", res)
	}
}

func TestAdminQueryOmitsIncludeDeleted(t *testing.T) {
	c := &capture{t: t, method: "POST", path: "/admin/db/app/query",
		body:   wantStr(`{"query":{"table":"t","count":true}}`),
		status: 200, respBody: `{"result":5}`}
	client := stub(t, c.handler)
	q := wire.Query{Table: "t", Count: true}
	if _, err := client.AdminQuery(context.Background(), "app", q, nil); err != nil {
		t.Fatalf("AdminQuery: %v", err)
	}
}

func TestEnvelopeErrorSurfaces(t *testing.T) {
	c := &capture{t: t, method: "POST", path: "/admin/create-db",
		body:   wantStr(`{"name":"app"}`),
		status: 403, respBody: `{"code":"FORBIDDEN","message":"no"}`}
	client := stub(t, c.handler)
	_, err := client.CreateDB(context.Background(), "app")
	if !rtdberrors.IsCode(err, rtdberrors.CodeForbidden) {
		t.Fatalf("want FORBIDDEN, got %v", err)
	}
}

func TestManageScheduleOKFalse(t *testing.T) {
	c := &capture{t: t, method: "POST", path: "/admin/db/app/schedules/s1/cancel",
		status: 200, respBody: `{"ok":false}`}
	client := stub(t, c.handler)
	ok, err := client.CancelSchedule(context.Background(), "app", "s1")
	if err != nil {
		t.Fatalf("CancelSchedule: %v", err)
	}
	if ok {
		t.Fatal("want ok=false")
	}
}

func TestCreateScheduleCarriesExternal(t *testing.T) {
	var body string
	c := &capture{t: t, method: "POST", path: "/admin/db/app/schedules",
		status: 200, respBody: `{"id":"s1"}`}
	// Wrap the capture handler to record the request body.
	client := stub(t, func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		body = string(b)
		c.handler(w, r)
	})
	if _, err := client.CreateSchedule(context.Background(), "app",
		wire.WhenAfterMs{Ms: 1000}, wire.Transaction{}, true); err != nil {
		t.Fatalf("CreateSchedule: %v", err)
	}
	if !strings.Contains(body, `"external":true`) {
		t.Fatalf("body missing external: %s", body)
	}

	// external=false must omit the field (the server defaults it).
	client2 := stub(t, func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		body = string(b)
		c.handler(w, r)
	})
	if _, err := client2.CreateSchedule(context.Background(), "app",
		wire.WhenAfterMs{Ms: 1000}, wire.Transaction{}, false); err != nil {
		t.Fatalf("CreateSchedule: %v", err)
	}
	if strings.Contains(body, "external") {
		t.Fatalf("body must omit external: %s", body)
	}
}

func TestExportDBRaw(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/admin/export-db" || r.URL.Query().Get("db") != "app" {
			t.Errorf("got %s %s?%s", r.Method, r.URL.Path, r.URL.RawQuery)
		}
		w.WriteHeader(200)
		_, _ = w.Write([]byte("line1\nline2\n"))
	}))
	defer srv.Close()
	client := NewAdminClient(srv.URL, testAdminKey)
	out, err := client.ExportDB(context.Background(), "app")
	if err != nil {
		t.Fatalf("ExportDB: %v", err)
	}
	if out != "line1\nline2\n" {
		t.Fatalf("got %q", out)
	}
}

func TestImportDBNDJSON(t *testing.T) {
	c := &capture{t: t, method: "POST", path: "/admin/import-db",
		ctype:  wantStr("application/x-ndjson"),
		body:   wantStr("line1\nline2\n"),
		status: 200, respBody: `{"ok":true}`}
	client := stub(t, c.handler)
	if err := client.ImportDB(context.Background(), "app", "line1\nline2\n"); err != nil {
		t.Fatalf("ImportDB: %v", err)
	}
}

// F1 fix-round pin: a 2xx {ok:false} body must surface as INTERNAL, like
// rust's expect_ok — the body is never swallowed as success.
func TestImportDBOKFalseIsError(t *testing.T) {
	c := &capture{t: t, method: "POST", path: "/admin/import-db",
		ctype:  wantStr("application/x-ndjson"),
		body:   wantStr("line1\n"),
		status: 200, respBody: `{"ok":false}`}
	client := stub(t, c.handler)
	err := client.ImportDB(context.Background(), "app", "line1\n")
	if !rtdberrors.IsCode(err, rtdberrors.CodeInternal) {
		t.Fatalf("want INTERNAL on ok=false, got %v", err)
	}
}

// The streaming export hands back the body before the server finishes: the
// handler holds the second chunk until the client has read the first.
func TestExportDBStreamDeliversIncrementally(t *testing.T) {
	gate := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/admin/export-db" || r.URL.Query().Get("db") != "app" {
			t.Errorf("got %s %s?%s", r.Method, r.URL.Path, r.URL.RawQuery)
		}
		_, _ = w.Write([]byte("line1\n"))
		w.(http.Flusher).Flush()
		<-gate
		_, _ = w.Write([]byte("line2\n"))
	}))
	defer srv.Close()
	client := NewAdminClient(srv.URL, testAdminKey)
	rc, err := client.ExportDBStream(context.Background(), "app")
	if err != nil {
		t.Fatalf("ExportDBStream: %v", err)
	}
	defer rc.Close()
	buf := make([]byte, 6)
	if _, err := io.ReadFull(rc, buf); err != nil || string(buf) != "line1\n" {
		t.Fatalf("first chunk: %q %v", buf, err)
	}
	close(gate)
	rest, err := io.ReadAll(rc)
	if err != nil || string(rest) != "line2\n" {
		t.Fatalf("rest: %q %v", rest, err)
	}
}

func TestExportDBStreamErrorEnvelope(t *testing.T) {
	c := &capture{t: t, method: "GET", path: "/admin/export-db",
		status: 404, respBody: `{"code":"NOT_FOUND","message":"no such db"}`}
	client := stub(t, c.handler)
	if _, err := client.ExportDBStream(context.Background(), "app"); !rtdberrors.IsCode(err, rtdberrors.CodeNotFound) {
		t.Fatalf("want NOT_FOUND, got %v", err)
	}
}

// Round trip: streaming export feeds streaming import byte-for-byte, and the
// upload is sent chunked (no Content-Length) from an io.Pipe, proving the
// body is not buffered client-side.
func TestStreamingExportImportRoundTrip(t *testing.T) {
	snapshot := "schema\n{\"_id\":\"1\"}\n{\"_id\":\"2\"}\n"
	var got string
	var length int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/admin/export-db":
			_, _ = w.Write([]byte(snapshot))
		case "/admin/import-db":
			if r.Header.Get("Content-Type") != "application/x-ndjson" {
				t.Errorf("content-type %q", r.Header.Get("Content-Type"))
			}
			length = r.ContentLength
			b, _ := io.ReadAll(r.Body)
			got = string(b)
			_, _ = w.Write([]byte(`{"ok":true}`))
		}
	}))
	defer srv.Close()
	client := NewAdminClient(srv.URL, testAdminKey)
	rc, err := client.ExportDBStream(context.Background(), "app")
	if err != nil {
		t.Fatalf("ExportDBStream: %v", err)
	}
	defer rc.Close()
	pr, pw := io.Pipe()
	go func() {
		_, err := io.Copy(pw, rc)
		pw.CloseWithError(err)
	}()
	if err := client.ImportDBStream(context.Background(), "app2", pr); err != nil {
		t.Fatalf("ImportDBStream: %v", err)
	}
	if got != snapshot {
		t.Fatalf("imported %q, want %q", got, snapshot)
	}
	if length != -1 {
		t.Fatalf("ContentLength = %d, want -1 (chunked)", length)
	}
}

func TestImportDBStreamOKFalseIsError(t *testing.T) {
	c := &capture{t: t, method: "POST", path: "/admin/import-db",
		ctype:  wantStr("application/x-ndjson"),
		body:   wantStr("line1\n"),
		status: 200, respBody: `{"ok":false}`}
	client := stub(t, c.handler)
	err := client.ImportDBStream(context.Background(), "app", strings.NewReader("line1\n"))
	if !rtdberrors.IsCode(err, rtdberrors.CodeInternal) {
		t.Fatalf("want INTERNAL on ok=false, got %v", err)
	}
}

func TestGetSignedUrlMintsWithTransformQuery(t *testing.T) {
	var gotQuery url.Values
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/api/storage/app/f1/signed-url" {
			t.Errorf("got %s %s", r.Method, r.URL.Path)
		}
		gotQuery = r.URL.Query()
		w.WriteHeader(200)
		_, _ = w.Write([]byte(`{"url":"https://rtdb.example/storage/f1?w=512&fit=contain&exp=5&sig=a","expiresAt":5}`))
	}))
	defer srv.Close()
	client := NewAdminClient(srv.URL, testAdminKey)
	w := 512
	out, err := client.GetSignedUrl(context.Background(), "app", "f1",
		&httpclient.TransformOpts{W: &w, Fit: httpclient.FitContain})
	if err != nil {
		t.Fatalf("GetSignedUrl: %v", err)
	}
	if out.URL != "https://rtdb.example/storage/f1?w=512&fit=contain&exp=5&sig=a" || out.ExpiresAt != 5 {
		t.Fatalf("got %+v", out)
	}
	if gotQuery.Get("w") != "512" || gotQuery.Get("fit") != "contain" {
		t.Fatalf("got query %v", gotQuery)
	}
}

func TestGetSignedUrlOmitsEmptyQuery(t *testing.T) {
	var gotQuery url.Values
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotQuery = r.URL.Query()
		w.WriteHeader(200)
		_, _ = w.Write([]byte(`{"url":"https://rtdb.example/storage/f1?exp=5&sig=a","expiresAt":5}`))
	}))
	defer srv.Close()
	client := NewAdminClient(srv.URL, testAdminKey)
	out, err := client.GetSignedUrl(context.Background(), "app", "f1", nil)
	if err != nil {
		t.Fatalf("GetSignedUrl: %v", err)
	}
	if out.ExpiresAt != 5 {
		t.Fatalf("got %+v", out)
	}
	if len(gotQuery) != 0 {
		t.Fatalf("query leaked: %v", gotQuery)
	}
}

func TestUploadFileRawBody(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/admin/db/app/storage" {
			t.Errorf("got %s %s", r.Method, r.URL.Path)
		}
		if r.Header.Get("Content-Type") != "image/png" {
			t.Errorf("got Content-Type %q", r.Header.Get("Content-Type"))
		}
		b, _ := io.ReadAll(r.Body)
		if !bytes.Equal(b, []byte{1, 2, 3}) {
			t.Errorf("got body %v", b)
		}
		w.WriteHeader(200)
		_, _ = w.Write([]byte(`{"id":"blob1"}`))
	}))
	defer srv.Close()
	client := NewAdminClient(srv.URL, testAdminKey)
	id, err := client.UploadFile(context.Background(), "app", []byte{1, 2, 3}, ptrStr("image/png"))
	if err != nil {
		t.Fatalf("UploadFile: %v", err)
	}
	if id != "blob1" {
		t.Fatalf("got %q", id)
	}
}

func TestDownloadBackupRawBytes(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/admin/backups/x.dump" {
			t.Errorf("got %s %s", r.Method, r.URL.Path)
		}
		w.WriteHeader(200)
		_, _ = w.Write([]byte{0, 1, 2, 255})
	}))
	defer srv.Close()
	client := NewAdminClient(srv.URL, testAdminKey)
	out, err := client.DownloadBackup(context.Background(), "x.dump")
	if err != nil {
		t.Fatalf("DownloadBackup: %v", err)
	}
	if !bytes.Equal(out, []byte{0, 1, 2, 255}) {
		t.Fatalf("got %v", out)
	}
}

func TestRestoreBackupSendsConfirmName(t *testing.T) {
	body := `{"name":"d.dump","confirm":"d.dump"}`
	c := &capture{t: t, method: "POST", path: "/admin/restore", body: &body,
		status: 200, respBody: `{"target":"rtdb_restored_1","instructions":"cut over"}`}
	client := stub(t, c.handler)
	res, err := client.RestoreBackup(context.Background(), "d.dump")
	if err != nil {
		t.Fatalf("RestoreBackup: %v", err)
	}
	if res.Target != "rtdb_restored_1" {
		t.Fatalf("got %+v", res)
	}
}

func TestMigrateSetDefaultDryRun(t *testing.T) {
	c := &capture{t: t, method: "POST", path: "/admin/db/app/migrate",
		body:   wantStr(`{"directives":[{"op":"setDefault","table":"t","field":"a","value":7}],"dryRun":true}`),
		status: 200, respBody: `{"applied":false,"schema":{"tables":{}},"directives":[{"op":"setDefault","affectedRows":0}]}`}
	client := stub(t, c.handler)
	res, err := client.MigrateSchema(context.Background(), "app", []Directive{
		DirectiveSetDefault{Table: "t", Field: "a", Value: wire.Number("7")},
	}, true)
	if err != nil {
		t.Fatalf("MigrateSchema: %v", err)
	}
	if res.Applied {
		t.Fatal("want applied=false")
	}
	if len(res.Directives) != 1 || res.Directives[0].Op != "setDefault" {
		t.Fatalf("got %+v", res.Directives)
	}
}

func TestMergeUsersDecodes(t *testing.T) {
	c := &capture{t: t, method: "POST", path: "/admin/merge-users",
		body:   wantStr(`{"anonUserId":"u1","realUserId":"u2","confirm":"u2"}`),
		status: 200, respBody: `{"dbs":{"app":{"tables":{"t":2},"conflicts":[]}},"storageRepointed":1,"sessionsRepointed":0,"anonDeleted":true}`}
	client := stub(t, c.handler)
	rep, err := client.MergeUsers(context.Background(), "u1", "u2")
	if err != nil {
		t.Fatalf("MergeUsers: %v", err)
	}
	app := rep.Dbs["app"]
	if app.Tables["t"] != 2 || !rep.AnonDeleted {
		t.Fatalf("got %+v", rep)
	}
}

func TestGetWorkflowDecodes(t *testing.T) {
	c := &capture{t: t, method: "GET", path: "/admin/db/app/workflows/wf1",
		status: 200, respBody: `{"id":"wf1","name":"drip","status":"success","currentStep":1,"stepCount":2,` +
			`"attempts":1,"createdAt":10,"updatedAt":20,"stepOutcomes":[{"stepIndex":0,"status":"success","attempts":1,"at":11}]}`}
	client := stub(t, c.handler)
	full, err := client.GetWorkflow(context.Background(), "app", "wf1")
	if err != nil {
		t.Fatalf("GetWorkflow: %v", err)
	}
	if full.ID != "wf1" || full.Status != wire.WorkflowStatusSuccess || len(full.StepOutcomes) != 1 {
		t.Fatalf("got %+v", full)
	}
}

func TestSignalWorkflowPayloadOmitted(t *testing.T) {
	c := &capture{t: t, method: "POST", path: "/admin/db/app/workflows/signal-test/signal",
		body:   wantStr(`{"name":"go"}`),
		status: 200, respBody: `{"ok":true}`}
	client := stub(t, c.handler)
	ok, err := client.SignalWorkflow(context.Background(), "app", "signal-test", "go", nil)
	if err != nil || !ok {
		t.Fatalf("SignalWorkflow: %v %v", ok, err)
	}
}

func TestPatchConfigCarriesRateLimitCeilings(t *testing.T) {
	body := `{"perTokenRpm":1200,"perDbRpm":9000}`
	resp := `{"port":8300,"publicUrl":"http://x","githubBaseUrl":"","githubApiUrl":"",
	"databaseUrlConfigured":true,"adminKeyConfigured":true,"githubConfigured":false,
	"googleConfigured":false,"gitlabConfigured":false,"oidcConfigured":false,
	"storageSignedUrls":{"mode":"databases","databases":["app"]},
	"hot":{"allowedOrigins":[],"sessionTtlDays":30,"maxFileSize":1000,
	"idempotencyTtlMs":10,"changeLogMaxRows":100000,"maxTablesPerDb":0,
	"maxStorageBytesPerDb":0,"maxSubsPerDb":0,"perTokenRpm":1200,"perDbRpm":9000},
	"version":"1.0.0","gitCommit":"abc","admins":[]}`
	c := &capture{t: t, method: "PATCH", path: "/admin/config", bearer: wantStr(testAdminKey),
		body: &body, status: 200, respBody: resp}
	client := stub(t, c.handler)
	cfg, err := client.PatchConfig(context.Background(), HotConfigPatch{
		PerTokenRPM: ptrI64(1200),
		PerDbRPM:    ptrI64(9000),
	})
	if err != nil {
		t.Fatalf("PatchConfig: %v", err)
	}
	if cfg.Hot.PerTokenRPM != 1200 || cfg.Hot.PerDbRPM != 9000 {
		t.Fatalf("got hot %+v", cfg.Hot)
	}
	if cfg.StorageSignedURLs.Mode != "databases" || len(cfg.StorageSignedURLs.Databases) != 1 || cfg.StorageSignedURLs.Databases[0] != "app" {
		t.Fatalf("got storageSignedUrls %+v", cfg.StorageSignedURLs)
	}
}

func TestAdminChanges(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/admin/db/app/changes" {
			t.Errorf("got %s %s", r.Method, r.URL.Path)
		}
		if r.Header.Get("Authorization") != "Bearer "+testAdminKey {
			t.Errorf("got Authorization %q", r.Header.Get("Authorization"))
		}
		got := r.URL.Query()
		want := url.Values{"since": {"40"}, "table": {"items"}, "limit": {"2"}}
		for k, v := range want {
			if got.Get(k) != v[0] {
				t.Errorf("query %s: got %q want %q", k, got.Get(k), v[0])
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ops":[{"seq":41,"table":"items","docId":"d41","kind":"patch","doc":{"title":"x"},"ts":10},` +
			`{"seq":42,"table":"items","docId":"d42","kind":"delete","doc":null,"ts":11}],` +
			`"nextSeq":42,"head":57,"logId":"0a1b2c3d4e5f6071"}`))
	}))
	defer srv.Close()
	client := NewAdminClient(srv.URL, testAdminKey)
	resp, err := client.AdminChanges(context.Background(), "app", 40, ptrStr("items"), ptrI64(2))
	if err != nil {
		t.Fatal(err)
	}
	if resp.NextSeq != 42 || resp.Head != 57 || resp.LogID != "0a1b2c3d4e5f6071" || len(resp.Ops) != 2 {
		t.Fatalf("resp %+v", resp)
	}
	if resp.Ops[0].Kind != wire.ChangeKindPatch || resp.Ops[0].DocID != "d41" {
		t.Fatalf("op0 %+v", resp.Ops[0])
	}
	if doc, ok := resp.Ops[0].Doc.(wire.Object); !ok || doc["title"] != wire.String("x") {
		t.Fatalf("op0 doc %#v", resp.Ops[0].Doc)
	}
	if _, ok := resp.Ops[1].Doc.(wire.Null); !ok || resp.Ops[1].Kind != wire.ChangeKindDelete {
		t.Fatalf("op1 %+v", resp.Ops[1])
	}
}

func TestAdminChangesOmittedOptionalParamsAndCursorExpired(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawQuery != "since=0" {
			t.Errorf("query %s", r.URL.RawQuery)
		}
		w.WriteHeader(http.StatusGone)
		_, _ = w.Write([]byte(`{"code":"CURSOR_EXPIRED","message":"cursor predates retention"}`))
	}))
	defer srv.Close()
	client := NewAdminClient(srv.URL, testAdminKey)
	_, err := client.AdminChanges(context.Background(), "app", 0, nil, nil)
	if !rtdberrors.IsCode(err, rtdberrors.CodeCursorExpired) {
		t.Fatalf("want CURSOR_EXPIRED, got %v", err)
	}
}

func TestMintTokenOptionsSchemaReadMarshal(t *testing.T) {
	for _, schemaRead := range []bool{false, true} {
		name := "omitted_when_false"
		if schemaRead {
			name = "included_when_true"
		}
		t.Run(name, func(t *testing.T) {
			body, err := json.Marshal(MintTokenOptions{SchemaRead: schemaRead})
			if err != nil {
				t.Fatal(err)
			}
			var fields map[string]json.RawMessage
			if err := json.Unmarshal(body, &fields); err != nil {
				t.Fatal(err)
			}
			value, present := fields["schemaRead"]
			if present != schemaRead {
				t.Fatalf("schemaRead presence = %v, want %v; body = %s", present, schemaRead, body)
			}
			if present && string(value) != "true" {
				t.Fatalf("schemaRead = %s, want true", value)
			}
		})
	}
}

func TestMintTokenWithOptionsSchemaReadBody(t *testing.T) {
	for _, tc := range []struct {
		name       string
		schemaRead bool
		body       string
	}{
		{"omitted_when_false", false, `{"db":"app","name":"ci"}`},
		{"included_when_true", true, `{"db":"app","name":"ci","schemaRead":true}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &capture{t: t, method: "POST", path: "/admin/mint-token", body: &tc.body,
				bearer: wantStr(testAdminKey), status: 200, respBody: `{"tokenId":"t1","token":"k"}`}
			client := stub(t, c.handler)
			tok, err := client.MintTokenWithOptions(context.Background(), "app", "ci", MintTokenOptions{
				SchemaRead: tc.schemaRead,
			})
			if err != nil {
				t.Fatalf("MintTokenWithOptions: %v", err)
			}
			if tok.TokenID != "t1" || tok.Token != "k" {
				t.Fatalf("unexpected token: %+v", tok)
			}
		})
	}
}

func TestTokenInfoSchemaReadAbsentOptional(t *testing.T) {
	for _, tc := range []struct {
		name       string
		field      string
		schemaRead bool
	}{
		{"missing_defaults_false", "", false},
		{"explicit_false", `,"schemaRead":false`, false},
		{"explicit_true", `,"schemaRead":true`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := `{"id":"t1","name":"ci","createdAt":1,"revoked":false,` +
				`"expiresAt":null,"readOnly":false,"tables":null` + tc.field + `}`
			var row TokenInfo
			if err := json.Unmarshal([]byte(body), &row); err != nil {
				t.Fatalf("token row: %v", err)
			}
			if row.SchemaRead != tc.schemaRead {
				t.Fatalf("SchemaRead = %v, want %v", row.SchemaRead, tc.schemaRead)
			}
		})
	}
}

func TestMintTokenWithOwnerBody(t *testing.T) {
	owner := "alice"
	c := &capture{t: t, method: "POST", path: "/admin/mint-token",
		body:   wantStr(`{"db":"app","name":"ci","owner":"alice"}`),
		status: 200, respBody: `{"tokenId":"t1","token":"k"}`}
	client := stub(t, c.handler)
	if _, err := client.MintTokenWithOptions(context.Background(), "app", "ci", MintTokenOptions{
		Owner: &owner,
	}); err != nil {
		t.Fatalf("MintTokenWithOptions: %v", err)
	}
}

func TestUpdateTokenWithOptionsOwnerBody(t *testing.T) {
	for _, tc := range []struct {
		name  string
		owner json.RawMessage
		body  string
	}{
		{"absent", nil, `{"tables":["items"]}`},
		{"set", json.RawMessage(`"alice"`), `{"tables":["items"],"owner":"alice"}`},
		{"clear", OwnerNull, `{"tables":["items"],"owner":null}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &capture{t: t, method: "PATCH", path: "/admin/token/t1", body: &tc.body,
				status: 200, respBody: `{"id":"t1","name":"ci","createdAt":1,"revoked":false,` +
					`"expiresAt":null,"readOnly":false,"tables":["items"],"owner":null}`}
			client := stub(t, c.handler)
			if _, err := client.UpdateTokenWithOptions(context.Background(), "t1", []string{"items"},
				UpdateTokenOptions{Owner: tc.owner}); err != nil {
				t.Fatalf("UpdateTokenWithOptions: %v", err)
			}
		})
	}
}

func TestUpdateTokenOwnerOmitsTables(t *testing.T) {
	for _, tc := range []struct {
		name  string
		owner *string
		body  string
	}{
		{"set", wantStr("alice"), `{"owner":"alice"}`},
		{"clear", nil, `{"owner":null}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &capture{t: t, method: "PATCH", path: "/admin/token/t1", body: &tc.body,
				status: 200, respBody: `{"id":"t1","name":"ci","createdAt":1,"revoked":false,` +
					`"expiresAt":null,"readOnly":false,"tables":["items"],"owner":null}`}
			client := stub(t, c.handler)
			if _, err := client.UpdateTokenOwner(context.Background(), "t1", tc.owner); err != nil {
				t.Fatalf("UpdateTokenOwner: %v", err)
			}
		})
	}
}

func TestTokenInfoOwner(t *testing.T) {
	for _, tc := range []struct {
		name  string
		field string
		want  *string
	}{
		{"null", `,"owner":null`, nil},
		{"string", `,"owner":"alice"`, wantStr("alice")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := `{"id":"t1","name":"ci","createdAt":1,"revoked":false,` +
				`"expiresAt":null,"readOnly":false,"tables":null` + tc.field + `}`
			var row TokenInfo
			if err := json.Unmarshal([]byte(body), &row); err != nil {
				t.Fatalf("token row: %v", err)
			}
			if (row.Owner == nil) != (tc.want == nil) || (row.Owner != nil && *row.Owner != *tc.want) {
				t.Fatalf("Owner = %v, want %v", row.Owner, tc.want)
			}
		})
	}
}

func TestInsertValuesMintEditAndDecode(t *testing.T) {
	rules := InsertValues{"events": {Field: "kind", Values: []string{"gate_result"}}}
	const wireRules = `{"events":{"field":"kind","values":["gate_result"]}}`
	mint := &capture{t: t, method: "POST", path: "/admin/mint-token",
		body:   wantStr(`{"db":"app","name":"ci","tables":["events"],"insertValues":` + wireRules + `}`),
		status: 200, respBody: `{"tokenId":"t1","token":"k"}`}
	if _, err := stub(t, mint.handler).MintTokenWithOptions(context.Background(), "app", "ci",
		MintTokenOptions{Tables: []string{"events"}, InsertValues: rules}); err != nil {
		t.Fatalf("MintTokenWithOptions: %v", err)
	}
	const row = `{"id":"t1","name":"ci","createdAt":1,"revoked":false,"expiresAt":null,"readOnly":false,"tables":["events"]`
	for _, tc := range []struct {
		rules InsertValues
		body  string
		reply string
	}{
		{rules, `{"insertValues":` + wireRules + `}`, row + `,"insertValues":` + wireRules + `}`},
		{nil, `{"insertValues":null}`, row + `}`},
	} {
		c := &capture{t: t, method: "PATCH", path: "/admin/token/t1", body: &tc.body, status: 200, respBody: tc.reply}
		got, err := stub(t, c.handler).UpdateTokenInsertValues(context.Background(), "t1", tc.rules)
		if err != nil {
			t.Fatalf("UpdateTokenInsertValues: %v", err)
		}
		if len(got.InsertValues) != len(tc.rules) || got.InsertValues["events"].Field != tc.rules["events"].Field {
			t.Fatalf("InsertValues = %v, want %v", got.InsertValues, tc.rules)
		}
	}
}

// One PATCH must be able to carry all three restrictions: editing them one at a
// time leaves a window in which the token is wider than either end state.
func TestPatchTokenSendsRestrictionsTogether(t *testing.T) {
	const rules = `{"events":{"field":"kind","values":["a"]}}`
	tables := json.RawMessage(`["events"]`)
	for _, tc := range []struct {
		name string
		opts UpdateTokenOptions
		body string
	}{
		{"all set", UpdateTokenOptions{Tables: tables, Owner: json.RawMessage(`"alice"`), InsertValues: json.RawMessage(rules)},
			`{"tables":["events"],"owner":"alice","insertValues":` + rules + `}`},
		{"all null", UpdateTokenOptions{Tables: TablesNull, Owner: OwnerNull, InsertValues: InsertValuesNull},
			`{"tables":null,"owner":null,"insertValues":null}`},
		{"all absent", UpdateTokenOptions{}, `{}`},
		{"tables only", UpdateTokenOptions{Tables: tables}, `{"tables":["events"]}`},
		{"rules only", UpdateTokenOptions{InsertValues: json.RawMessage(rules)}, `{"insertValues":` + rules + `}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &capture{t: t, method: "PATCH", path: "/admin/token/t1", body: &tc.body,
				status: 200, respBody: `{"id":"t1","name":"ci","createdAt":1,"revoked":false,` +
					`"expiresAt":null,"readOnly":false,"tables":["events"],"owner":null}`}
			if _, err := stub(t, c.handler).PatchToken(context.Background(), "t1", tc.opts); err != nil {
				t.Fatalf("PatchToken: %v", err)
			}
		})
	}
}

func TestUpdateTokenWithOptionsRefusesTablesTwice(t *testing.T) {
	client := stub(t, func(http.ResponseWriter, *http.Request) { t.Error("request sent") })
	if _, err := client.UpdateTokenWithOptions(context.Background(), "t1", []string{"items"},
		UpdateTokenOptions{Tables: TablesNull}); err == nil {
		t.Fatal("conflicting tables arguments must be refused")
	}
}

func TestAdminChangesFromOmitsAnAbsentCursor(t *testing.T) {
	var queries []string
	client := stub(t, func(w http.ResponseWriter, r *http.Request) {
		queries = append(queries, r.URL.RawQuery)
		_, _ = w.Write([]byte(`{"ops":[],"nextSeq":7,"head":7,"logId":"L"}`))
	})
	if _, err := client.AdminChangesFrom(context.Background(), "app", nil, nil, nil); err != nil {
		t.Fatal(err)
	}
	since := int64(7)
	if _, err := client.AdminChangesFrom(context.Background(), "app", &since, nil, nil); err != nil {
		t.Fatal(err)
	}
	if len(queries) != 2 || queries[0] != "" || queries[1] != "since=7" {
		t.Fatalf("queries = %q", queries)
	}
}

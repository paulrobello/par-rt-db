package admin

import (
	"encoding/json"
	"os"
	"reflect"
	"testing"
)

// The server builds these two shapes from its real structs
// (protocol::tests::admin_http_shapes_fixture_parity).
func httpShape(t *testing.T, name string) json.RawMessage {
	t.Helper()
	raw, err := os.ReadFile("../../wire-corpus/http-shapes.json")
	if err != nil {
		t.Fatalf("read http-shapes.json: %v", err)
	}
	var shapes map[string]json.RawMessage
	if err := json.Unmarshal(raw, &shapes); err != nil {
		t.Fatalf("parse http-shapes.json: %v", err)
	}
	return shapes[name]
}

// assertKeepsEveryKey decodes the shape and requires the re-encoded value to
// carry every key with the same value, so a field the type lacks fails.
func assertKeepsEveryKey(t *testing.T, shape json.RawMessage, dst any) {
	t.Helper()
	if err := json.Unmarshal(shape, dst); err != nil {
		t.Fatalf("decode: %v", err)
	}
	back, err := json.Marshal(dst)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	var want, got any
	if err := json.Unmarshal(shape, &want); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(back, &got); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(want, got) {
		t.Fatalf("shape lost on decode:\nwant %s\ngot  %s", shape, back)
	}
}

// addLaterField appends a field a newer server might send.
func addLaterField(shape json.RawMessage) []byte {
	var m map[string]any
	_ = json.Unmarshal(shape, &m)
	m["zzLater"] = 1
	out, _ := json.Marshal(m)
	return out
}

func TestShapeMetricsSnapshot(t *testing.T) {
	shape := httpShape(t, "metricsSnapshot")
	assertKeepsEveryKey(t, shape, &MetricsSnapshot{})
	if err := json.Unmarshal(addLaterField(shape), &MetricsSnapshot{}); err != nil {
		t.Fatalf("a later counter must be ignored: %v", err)
	}
}

func TestShapeSlowQueryEntry(t *testing.T) {
	shape := httpShape(t, "slowQueryEntry")
	assertKeepsEveryKey(t, shape, &SlowQueryEntry{})
	if err := json.Unmarshal(addLaterField(shape), &SlowQueryEntry{}); err != nil {
		t.Fatalf("a later field must be ignored: %v", err)
	}
}

// The server omits params and the stage timings by default.
func TestSlowQueryEntryWithoutOptionalFields(t *testing.T) {
	var got SlowQueryEntry
	body := `{"startedAtMs":1,"durationMs":900,"db":"app","table":"t","terminal":"select","sql":"SELECT 1"}`
	if err := json.Unmarshal([]byte(body), &got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if got.Params != nil || got.AuthStageUs != nil || got.RateLimitStageUs != nil || got.SchemaStageUs != nil {
		t.Fatalf("got %+v", got)
	}
}

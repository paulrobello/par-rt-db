package inmemory

import (
	"encoding/json"
	"math"
	"strconv"
	"strings"

	"github.com/paulrobello/par-rt-db/go-client/wire"
)

// idempotentResult is one cached keyed transaction.
type idempotentResult struct {
	fingerprint string
	results     []wire.StepResult
}

// idempotencyFingerprint renders the text an idempotency key is bound to: the
// transaction's wire JSON with sorted object keys and integral floats written
// as integers, so 1 and 1.0 compare equal (server idempotency_fingerprint).
func idempotencyFingerprint(txn wire.Transaction) (string, error) {
	raw, err := json.Marshal(txn)
	if err != nil {
		return "", err
	}
	tree, err := wire.UnmarshalJSON(raw)
	if err != nil {
		return "", err
	}
	return canonical(canonicalizeNumbers(tree)), nil
}

func canonicalizeNumbers(v wire.JSONValue) wire.JSONValue {
	const maxExact = 1 << 53
	switch t := v.(type) {
	case wire.Number:
		// serde_json keeps an integer literal only when it fits i64 or u64;
		// -0 and anything wider parse as floats there.
		if s := string(t); s != "-0" && !strings.ContainsAny(s, ".eE") {
			if _, err := strconv.ParseInt(s, 10, 64); err == nil {
				return t
			}
			if _, err := strconv.ParseUint(s, 10, 64); err == nil {
				return t
			}
		}
		f, err := strconv.ParseFloat(string(t), 64)
		if err != nil {
			return t
		}
		if f == math.Trunc(f) && math.Abs(f) < maxExact {
			return wire.Number(strconv.FormatInt(int64(f), 10))
		}
		return wire.Number(strconv.FormatFloat(f, 'g', -1, 64))
	case wire.Array:
		out := make(wire.Array, len(t))
		for i, item := range t {
			out[i] = canonicalizeNumbers(item)
		}
		return out
	case wire.Object:
		out := make(wire.Object, len(t))
		for k, item := range t {
			out[k] = canonicalizeNumbers(item)
		}
		return out
	default:
		return v
	}
}

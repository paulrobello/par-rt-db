// go-client/admin/dbs.go
package admin

// Mirrors rust-client/src/admin/mod.rs — databases, schema, and tokens.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"

	rtdberrors "github.com/paulrobello/par-rt-db/go-client/errors"
	"github.com/paulrobello/par-rt-db/go-client/wire"
)

// CreateDB: POST /admin/create-db {name} → {ok:true, creationId}. Returns the
// database's creation identity; pass it to DeleteDBIf for a
// delete-then-recreate-safe delete.
func (c *AdminClient) CreateDB(ctx context.Context, name string) (string, error) {
	var resp struct {
		OK         bool   `json:"ok"`
		CreationID string `json:"creationId"`
	}
	if err := c.api.Call(ctx, methodPost, "/admin/create-db", map[string]any{"name": name}, &resp); err != nil {
		return "", err
	}
	if !resp.OK {
		return "", rtdberrors.New(rtdberrors.CodeInternal, "admin request returned ok=false")
	}
	return resp.CreationID, nil
}

// DeleteDB: POST /admin/delete-db {name, confirm} → {ok:true}. The server
// rejects unless confirm == name exactly.
func (c *AdminClient) DeleteDB(ctx context.Context, name, confirm string) error {
	return c.DeleteDBIf(ctx, name, confirm, "")
}

// DeleteDBIf is DeleteDB with an expected creation identity (as returned by
// CreateDB). A non-empty expectedCreationID that differs from the database's
// current identity fails with CONFLICT and deletes nothing; "" omits the check.
func (c *AdminClient) DeleteDBIf(ctx context.Context, name, confirm, expectedCreationID string) error {
	body := map[string]any{"name": name, "confirm": confirm}
	if expectedCreationID != "" {
		body["expectedCreationId"] = expectedCreationID
	}
	return c.ok(ctx, methodPost, "/admin/delete-db", body)
}

// PushSchema: POST /admin/push-schema {db, schema} → {ok:true}.
func (c *AdminClient) PushSchema(ctx context.Context, db string, schema wire.JSONValue) error {
	return c.ok(ctx, methodPost, "/admin/push-schema", map[string]any{"db": db, "schema": schema})
}

// PreviewSchema: POST /admin/db/{db}/schema/preview {schema} →
// SchemaPreviewDiff. Pure/advisory — validates and diffs without applying.
func (c *AdminClient) PreviewSchema(ctx context.Context, db string, schema wire.JSONValue) (*SchemaPreviewDiff, error) {
	var out SchemaPreviewDiff
	if err := c.api.Call(ctx, methodPost, fmt.Sprintf("/admin/db/%s/schema/preview", db),
		map[string]any{"schema": schema}, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// MigrateSchema: POST /admin/db/{db}/migrate {directives, dryRun} →
// MigrateResult. On dryRun nothing commits; the returned Schema previews
// the derived shape.
func (c *AdminClient) MigrateSchema(ctx context.Context, db string, directives []Directive, dryRun bool) (*MigrateResult, error) {
	var out MigrateResult
	if err := c.api.Call(ctx, methodPost, fmt.Sprintf("/admin/db/%s/migrate", db),
		map[string]any{"directives": directives, "dryRun": dryRun}, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// ListDBs: GET /admin/dbs → the database names.
func (c *AdminClient) ListDBs(ctx context.Context) ([]string, error) {
	var resp struct {
		Databases []string `json:"databases"`
	}
	if err := c.get(ctx, "/admin/dbs", nil, &resp); err != nil {
		return nil, err
	}
	return resp.Databases, nil
}

// MintToken mints a full-access token (no expiry, read-write, all tables).
func (c *AdminClient) MintToken(ctx context.Context, db, name string) (*MintedToken, error) {
	return c.MintTokenWithOptions(ctx, db, name, MintTokenOptions{})
}

// MintTokenWithOptions: POST /admin/mint-token with the capability fields
// the caller set; omitted fields take the server defaults.
func (c *AdminClient) MintTokenWithOptions(ctx context.Context, db, name string, opts MintTokenOptions) (*MintedToken, error) {
	body := struct {
		DB   string `json:"db"`
		Name string `json:"name"`
		MintTokenOptions
	}{DB: db, Name: name, MintTokenOptions: opts}
	var out MintedToken
	if err := c.api.Call(ctx, methodPost, "/admin/mint-token", body, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// RevokeToken: POST /admin/revoke-token {tokenId} → {ok:true}.
func (c *AdminClient) RevokeToken(ctx context.Context, tokenID string) error {
	return c.ok(ctx, methodPost, "/admin/revoke-token", map[string]any{"tokenId": tokenID})
}

// UpdateToken: PATCH /admin/token/{tokenID} {tables} → the updated TokenInfo.
// Tables is a FULL REPLACE of the token's allowlist — an empty slice is the
// documented no-restriction form — and the change is live on already-open
// connections. An unknown tokenID is NOT_FOUND; unknown body fields are
// rejected BAD_REQUEST.
func (c *AdminClient) UpdateToken(ctx context.Context, tokenID string, tables []string) (*TokenInfo, error) {
	return c.UpdateTokenWithOptions(ctx, tokenID, tables, UpdateTokenOptions{})
}

// UpdateTokenWithOptions is UpdateToken plus the optional owner-scope and
// insert-rule edits. tables is still a full replace: a nil slice sends null,
// which removes the restriction. Use PatchToken to leave tables unchanged.
func (c *AdminClient) UpdateTokenWithOptions(ctx context.Context, tokenID string, tables []string, opts UpdateTokenOptions) (*TokenInfo, error) {
	if opts.Tables != nil {
		return nil, errors.New("admin: pass tables as the argument or use PatchToken, not opts.Tables")
	}
	body := struct {
		Tables []string `json:"tables"`
		UpdateTokenOptions
	}{Tables: tables, UpdateTokenOptions: opts}
	var out TokenInfo
	if err := c.api.Call(ctx, methodPatch, fmt.Sprintf("/admin/token/%s", tokenID),
		body, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// PatchToken: PATCH /admin/token/{tokenID} with exactly the fields set in opts
// → the updated TokenInfo. The server applies them atomically, so a token never
// passes through a state wider than the old or the new restrictions.
func (c *AdminClient) PatchToken(ctx context.Context, tokenID string, opts UpdateTokenOptions) (*TokenInfo, error) {
	var out TokenInfo
	if err := c.api.Call(ctx, methodPatch, fmt.Sprintf("/admin/token/%s", tokenID),
		opts, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// UpdateTokenOwner: PATCH /admin/token/{tokenID} {owner} → the updated
// TokenInfo. Only the owner scope changes; the table allowlist is left as it
// is. A nil owner clears the scope (full-row access again).
func (c *AdminClient) UpdateTokenOwner(ctx context.Context, tokenID string, owner *string) (*TokenInfo, error) {
	var out TokenInfo
	if err := c.api.Call(ctx, methodPatch, fmt.Sprintf("/admin/token/%s", tokenID),
		map[string]any{"owner": owner}, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// UpdateTokenInsertValues: PATCH /admin/token/{tokenID} {insertValues} → the
// updated TokenInfo. rules replaces all insert rules, and nil or empty clears
// them. The table allowlist and the owner scope are left as they are.
func (c *AdminClient) UpdateTokenInsertValues(ctx context.Context, tokenID string, rules InsertValues) (*TokenInfo, error) {
	var out TokenInfo
	if err := c.api.Call(ctx, methodPatch, fmt.Sprintf("/admin/token/%s", tokenID),
		map[string]any{"insertValues": rules}, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// AllowlistAdd: POST /admin/allowlist {db, action:"add", email} → {ok:true}.
func (c *AdminClient) AllowlistAdd(ctx context.Context, db, email string) error {
	return c.allowlist(ctx, db, "add", email)
}

// AllowlistRemove: POST /admin/allowlist {db, action:"remove", email}.
func (c *AdminClient) AllowlistRemove(ctx context.Context, db, email string) error {
	return c.allowlist(ctx, db, "remove", email)
}

func (c *AdminClient) allowlist(ctx context.Context, db, action, email string) error {
	return c.ok(ctx, methodPost, "/admin/allowlist",
		map[string]any{"db": db, "action": action, "email": email})
}

// AllowlistList: GET /admin/allowlist?db= → the allowlisted emails.
func (c *AdminClient) AllowlistList(ctx context.Context, db string) ([]string, error) {
	var resp struct {
		Emails []string `json:"emails"`
	}
	if err := c.get(ctx, "/admin/allowlist", url.Values{"db": {db}}, &resp); err != nil {
		return nil, err
	}
	return resp.Emails, nil
}

// AdminsList: GET /admin/admins → the admin allowlist rows.
func (c *AdminClient) AdminsList(ctx context.Context) ([]AdminMember, error) {
	var resp struct {
		Admins []AdminMember `json:"admins"`
	}
	if err := c.get(ctx, "/admin/admins", nil, &resp); err != nil {
		return nil, err
	}
	return resp.Admins, nil
}

// AdminsAdd: POST /admin/admins {email, githubId?} → {ok:true}.
func (c *AdminClient) AdminsAdd(ctx context.Context, email string, githubID *int64) error {
	body := struct {
		Email    string `json:"email"`
		GithubID *int64 `json:"githubId,omitempty"`
	}{Email: email, GithubID: githubID}
	return c.ok(ctx, methodPost, "/admin/admins", body)
}

// AdminsRemove: DELETE /admin/admins {email} → {ok:true}.
func (c *AdminClient) AdminsRemove(ctx context.Context, email string) error {
	return c.ok(ctx, methodDelete, "/admin/admins", map[string]any{"email": email})
}

// GetSchema: GET /admin/dbs/{db}/schema → the database's pushed schema.
func (c *AdminClient) GetSchema(ctx context.Context, db string) (wire.JSONValue, error) {
	return c.jsonValue(ctx, fmt.Sprintf("/admin/dbs/%s/schema", db), nil)
}

// GetJSONSchema: GET /admin/db/{db}/schema/json-schema → the pushed schema as a
// JSON Schema (draft 2020-12) document, one $defs entry per table.
func (c *AdminClient) GetJSONSchema(ctx context.Context, db string) (wire.JSONValue, error) {
	return c.jsonValue(ctx, fmt.Sprintf("/admin/db/%s/schema/json-schema", db), nil)
}

// SchemaHistory: GET /admin/db/{db}/schema/history → newest-first snapshot
// summaries; limit/offset optional paging.
func (c *AdminClient) SchemaHistory(ctx context.Context, db string, limit, offset *int64) ([]SchemaHistorySummary, error) {
	q := url.Values{}
	if limit != nil {
		q.Set("limit", fmt.Sprintf("%d", *limit))
	}
	if offset != nil {
		q.Set("offset", fmt.Sprintf("%d", *offset))
	}
	var resp struct {
		Entries []SchemaHistorySummary `json:"entries"`
	}
	if err := c.get(ctx, fmt.Sprintf("/admin/db/%s/schema/history", db), q, &resp); err != nil {
		return nil, err
	}
	return resp.Entries, nil
}

// SchemaHistoryGet: GET /admin/db/{db}/schema/history/{version} → one full
// snapshot including the schema blob.
func (c *AdminClient) SchemaHistoryGet(ctx context.Context, db string, version int64) (*SchemaHistoryEntry, error) {
	var out SchemaHistoryEntry
	if err := c.get(ctx, fmt.Sprintf("/admin/db/%s/schema/history/%d", db, version), nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// RestoreSchema: POST /admin/db/{db}/schema/restore {version, confirm} →
// the restored version. confirm must equal the db name.
func (c *AdminClient) RestoreSchema(ctx context.Context, db string, version int64, confirm string) (int64, error) {
	var resp struct {
		RestoredTo int64 `json:"restoredTo"`
	}
	body := map[string]any{"version": version, "confirm": confirm}
	if err := c.api.Call(ctx, methodPost, fmt.Sprintf("/admin/db/%s/schema/restore", db), body, &resp); err != nil {
		return 0, err
	}
	return resp.RestoredTo, nil
}

// DBStats: GET /admin/dbs/{db}/stats → per-table counts + quota usage.
func (c *AdminClient) DBStats(ctx context.Context, db string) (*DbStats, error) {
	var out DbStats
	if err := c.get(ctx, fmt.Sprintf("/admin/dbs/%s/stats", db), nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// ListTokens: GET /admin/tokens?db= → the database's machine tokens.
func (c *AdminClient) ListTokens(ctx context.Context, db string) ([]TokenInfo, error) {
	var resp struct {
		Tokens []TokenInfo `json:"tokens"`
	}
	if err := c.get(ctx, "/admin/tokens", url.Values{"db": {db}}, &resp); err != nil {
		return nil, err
	}
	return resp.Tokens, nil
}

// ExportDB: GET /admin/export-db?db= → the schema + every document as JSONL.
func (c *AdminClient) ExportDB(ctx context.Context, db string) (string, error) {
	data, err := c.raw(ctx, methodGet, withQuery("/admin/export-db", url.Values{"db": {db}}), "", nil)
	if err != nil {
		return "", err
	}
	return string(data), nil
}

// ImportDB: POST /admin/import-db?db= with an application/x-ndjson body of
// an ExportDB snapshot → {ok:true}, routed through the expect_ok analog.
func (c *AdminClient) ImportDB(ctx context.Context, db, jsonl string) error {
	data, err := c.raw(ctx, methodPost, withQuery("/admin/import-db", url.Values{"db": {db}}),
		"application/x-ndjson", []byte(jsonl))
	if err != nil {
		return err
	}
	return decodeImportAck(data)
}

// decodeImportAck decodes the {ok:true} import ack; ok=false is INTERNAL.
func decodeImportAck(data []byte) error {
	var resp struct {
		OK bool `json:"ok"`
	}
	if err := json.Unmarshal(data, &resp); err != nil {
		return fmt.Errorf("admin: decode import ack: %w", err)
	}
	if !resp.OK {
		return rtdberrors.New(rtdberrors.CodeInternal, "admin request returned ok=false")
	}
	return nil
}

// ExportDBStream: GET /admin/export-db?db= → the same JSONL bytes as ExportDB,
// returned as an open stream the server fills incrementally. The caller must
// Close it. Prefer this over ExportDB for large databases: memory stays
// bounded by the reader's own buffering.
func (c *AdminClient) ExportDBStream(ctx context.Context, db string) (io.ReadCloser, error) {
	return c.api.RawStream(ctx, methodGet, withQuery("/admin/export-db", url.Values{"db": {db}}), "", nil)
}

// ImportDBStream is the streaming companion to ImportDB: body (an ExportDB
// snapshot as JSONL) is uploaded as it is read, never buffered whole, so
// imports of large databases stay bounded in client memory. The {ok:true} ack
// is checked like ImportDB's.
func (c *AdminClient) ImportDBStream(ctx context.Context, db string, body io.Reader) error {
	if body == nil {
		body = http.NoBody
	}
	rc, err := c.api.RawStream(ctx, methodPost, withQuery("/admin/import-db", url.Values{"db": {db}}),
		"application/x-ndjson", body)
	if err != nil {
		return err
	}
	defer rc.Close()
	data, err := io.ReadAll(io.LimitReader(rc, 1<<20))
	if err != nil {
		return fmt.Errorf("admin: read import ack: %w", err)
	}
	return decodeImportAck(data)
}

// CloneDB: POST /admin/clone-db?from=&to= → {ok:true}. Clones schema +
// documents server-side; storage blobs and scheduled transactions are not
// copied.
func (c *AdminClient) CloneDB(ctx context.Context, from, to string) error {
	q := url.Values{"from": {from}, "to": {to}}
	return c.ok(ctx, methodPost, withQuery("/admin/clone-db", q), nil)
}

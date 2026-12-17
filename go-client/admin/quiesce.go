package admin

import (
	"context"
	"fmt"
	"net/url"
	"strconv"
)

// QuiesceState reports the active write fence and its generation.
type QuiesceState struct {
	Quiesced   bool  `json:"quiesced"`
	Generation int64 `json:"generation"`
}

// GetQuiesce reads the active write fence for db.
func (c *AdminClient) GetQuiesce(ctx context.Context, db string) (*QuiesceState, error) {
	var out QuiesceState
	if err := c.get(ctx, "/admin/db/"+url.PathEscape(db)+"/quiesce", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// Quiesce drains writes and returns the generation required to reopen db.
func (c *AdminClient) Quiesce(ctx context.Context, db string) (*QuiesceState, error) {
	var out QuiesceState
	if err := c.api.Call(ctx, methodPost, "/admin/db/"+url.PathEscape(db)+"/quiesce", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// Unquiesce reopens writes only for the specified generation.
func (c *AdminClient) Unquiesce(ctx context.Context, db string, generation int64) (*QuiesceState, error) {
	if generation < 0 {
		return nil, fmt.Errorf("admin: invalid quiesce generation")
	}
	var out QuiesceState
	if err := c.api.CallWithHeaders(ctx, methodDelete, "/admin/db/"+url.PathEscape(db)+"/quiesce", nil, &out,
		map[string]string{"x-rtdb-quiesce-generation": strconv.FormatInt(generation, 10)}); err != nil {
		return nil, err
	}
	return &out, nil
}

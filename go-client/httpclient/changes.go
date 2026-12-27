// go-client/httpclient/changes.go
package httpclient

// The resumable per-db change feed — GET /api/db/{db}/changes.

import (
	"context"
	"net/url"
	"strconv"

	"github.com/paulrobello/par-rt-db/go-client/wire"
)

// Changes returns the committed ops strictly after since, oldest first.
// table = "" means all tables; limit <= 0 takes the server default (500,
// clamped to 1000). Advance with since = resp.NextSeq. A CURSOR_EXPIRED error
// means the cursor predates retention (or is ahead of the log), and since = 0
// does too once the first op is trimmed. To resync, call ChangesFrom with a nil
// since and keep its Head and LogID, re-read the data you mirror, then resume
// with since = Head.
func (c *Client) Changes(ctx context.Context, since int64, table string, limit int) (*wire.ChangeFeedResponse, error) {
	return c.ChangesFrom(ctx, &since, table, limit)
}

// ChangesFrom is Changes with an optional cursor: a nil since is omitted from
// the request, which starts at the oldest retained op and never returns
// CURSOR_EXPIRED. Pass each page's NextSeq for the next one.
func (c *Client) ChangesFrom(ctx context.Context, since *int64, table string, limit int) (*wire.ChangeFeedResponse, error) {
	q := url.Values{}
	if since != nil {
		q.Set("since", strconv.FormatInt(*since, 10))
	}
	if table != "" {
		q.Set("table", table)
	}
	if limit > 0 {
		q.Set("limit", strconv.Itoa(limit))
	}
	path := "/api/db/" + url.PathEscape(c.db) + "/changes"
	if len(q) > 0 {
		path += "?" + q.Encode()
	}
	var out wire.ChangeFeedResponse
	if err := c.do(ctx, http_GET, path, nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

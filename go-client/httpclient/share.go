package httpclient

import (
	"context"
	"fmt"
	"net/url"
	"strconv"
)

// ShareGrant is a bearer capability for one document and optional blob.
type ShareGrant struct {
	Token     string `json:"token"`
	URL       string `json:"url"`
	ExpiresAt int64  `json:"expiresAt"`
}

// FetchSchema reads the pushed schema using this client's machine credential.
func (c *Client) FetchSchema(ctx context.Context) (map[string]any, error) {
	var out map[string]any
	if err := c.do(ctx, http_GET, "/api/db/"+url.PathEscape(c.db)+"/schema", nil, &out); err != nil {
		return nil, err
	}
	return out, nil
}

// MintShareGrant issues a time-limited grant for one document and optional blob.
func (c *Client) MintShareGrant(ctx context.Context, table, id string, blobID *string, ttlSeconds *int64) (*ShareGrant, error) {
	body := map[string]any{"table": table, "id": id}
	if blobID != nil {
		body["blobId"] = *blobID
	}
	if ttlSeconds != nil {
		body["ttlSeconds"] = *ttlSeconds
	}
	var out ShareGrant
	if err := c.do(ctx, http_POST, "/api/db/"+url.PathEscape(c.db)+"/share-grants", body, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// RevokeShareGrant revokes a grant in this client's configured database.
func (c *Client) RevokeShareGrant(ctx context.Context, token string) error {
	segment, err := shareSegment(token)
	if err != nil {
		return err
	}
	var out struct {
		OK bool `json:"ok"`
	}
	if err := c.do(ctx, http_DELETE, "/api/db/"+url.PathEscape(c.db)+"/share-grants/"+segment, nil, &out); err != nil {
		return err
	}
	if !out.OK {
		return fmt.Errorf("httpclient: revoke share grant returned ok=false")
	}
	return nil
}

// ReadShare reads the granted document without sending this client's token.
func (c *Client) ReadShare(ctx context.Context, token string) (map[string]any, error) {
	var out map[string]any
	if err := c.publicShare(ctx, token, "", &out); err != nil {
		return nil, err
	}
	return out, nil
}

// GetShareSignedURL signs the blob bound to a grant without authentication.
func (c *Client) GetShareSignedURL(ctx context.Context, token string, ttlSeconds *int64) (*SignedUrl, error) {
	suffix := "/signed-url"
	if ttlSeconds != nil {
		suffix += "?ttlSeconds=" + strconv.FormatInt(*ttlSeconds, 10)
	}
	var out SignedUrl
	if err := c.publicShare(ctx, token, suffix, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *Client) publicShare(ctx context.Context, token, suffix string, out any) error {
	segment, err := shareSegment(token)
	if err != nil {
		return err
	}
	return c.doWithHeaders(ctx, http_GET, "/share/"+segment+suffix, nil, out, nil, nil)
}

func shareSegment(token string) (string, error) {
	if token == "" || token == "." || token == ".." {
		return "", fmt.Errorf("httpclient: invalid share token")
	}
	return url.PathEscape(token), nil
}

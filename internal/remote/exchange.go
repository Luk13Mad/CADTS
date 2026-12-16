package remote

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/Luk13Mad/cadts/internal/model"
)

// SubjectGrant obtains a current exchangeable user grant server-side. It may
// refresh its grant or return ErrReauthorization if the user must intervene.
type SubjectGrant func(context.Context, model.Caller, string) (string, error)

type TokenExchange struct {
	Endpoint          string
	ClientID          string
	ClientSecret      string
	Grant             SubjectGrant
	Client            *http.Client
	AllowLoopbackHTTP bool
}

func (x TokenExchange) Token(ctx context.Context, caller model.Caller, id string, connection Connection, scope string) (string, error) {
	target, err := endpoint(x.Endpoint, x.AllowLoopbackHTTP)
	if err != nil {
		return "", err
	}
	if x.Grant == nil || x.ClientID == "" || x.ClientSecret == "" {
		return "", fmt.Errorf("token exchange is missing client credentials or grant source")
	}
	grant, err := x.Grant(ctx, caller, id)
	if err != nil {
		return "", err
	}
	if grant == "" {
		return "", ErrReauthorization
	}
	form := url.Values{
		"grant_type":         {"urn:ietf:params:oauth:grant-type:token-exchange"},
		"subject_token_type": {"urn:ietf:params:oauth:token-type:access_token"},
		"subject_token":      {grant},
		"audience":           {connection.Audience},
		"scope":              {scope},
	}
	request, err := http.NewRequestWithContext(ctx, "POST", target.String(), strings.NewReader(form.Encode()))
	if err != nil {
		return "", err
	}
	request.SetBasicAuth(x.ClientID, x.ClientSecret)
	request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	response, err := noRedirectClient(x.Client).Do(request)
	if err != nil {
		return "", fmt.Errorf("provider token exchange: %w", err)
	}
	defer response.Body.Close()
	var body struct {
		Token string `json:"access_token"`
		Type  string `json:"token_type"`
		Error string `json:"error"`
	}
	if err := json.NewDecoder(io.LimitReader(response.Body, 1<<20)).Decode(&body); err != nil {
		if response.StatusCode != http.StatusOK {
			return "", fmt.Errorf("token exchange failed with HTTP %d", response.StatusCode)
		}
		return "", fmt.Errorf("invalid token exchange response")
	}
	if body.Error == "invalid_grant" || body.Error == "interaction_required" {
		return "", ErrReauthorization
	}
	if response.StatusCode != http.StatusOK || !strings.EqualFold(body.Type, "Bearer") || body.Token == "" {
		return "", fmt.Errorf("token exchange denied with HTTP %d", response.StatusCode)
	}
	return body.Token, nil
}

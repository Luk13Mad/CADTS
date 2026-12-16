package storage

import (
	"bytes"
	"cmp"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/Luk13Mad/cadts/internal/workbench"
)

const payloadFormatV1 = "v1"

// S3Config configures an S3-compatible immutable object store.
type S3Config struct {
	Endpoint        string
	Region          string
	Bucket          string
	Prefix          string
	AccessKeyID     string
	SecretAccessKey string
	SessionToken    string
	ForcePathStyle  bool
	Client          *http.Client
}

// S3Store implements workbench.PayloadStore and workbench.ListablePayloadStore
// against an S3-compatible HTTP object storage endpoint using AWS SigV4.
type S3Store struct {
	endpoint       *url.URL
	region         string
	bucket         string
	prefix         string
	accessKeyID    string
	secretKey      string
	sessionToken   string
	forcePathStyle bool
	client         *http.Client
}

var (
	_ workbench.PayloadStore         = (*S3Store)(nil)
	_ workbench.ListablePayloadStore = (*S3Store)(nil)
)

// LoadS3Credentials loads S3 access keys from a JSON secret file or environment variables.
func LoadS3Credentials(secretFile string, getenv func(string) string) (accessKeyID, secretAccessKey, sessionToken string, err error) {
	if getenv == nil {
		getenv = os.Getenv
	}
	if strings.TrimSpace(secretFile) != "" {
		raw, err := os.ReadFile(secretFile)
		if err != nil {
			return "", "", "", fmt.Errorf("read storage credentials %q: %w", secretFile, err)
		}
		var doc struct {
			AccessKeyID     string `json:"accessKeyId"`
			SecretAccessKey string `json:"secretAccessKey"`
			SessionToken    string `json:"sessionToken"`
		}
		if err := json.Unmarshal(raw, &doc); err != nil {
			return "", "", "", fmt.Errorf("decode storage credentials %q: %w", secretFile, err)
		}
		accessKeyID = strings.TrimSpace(doc.AccessKeyID)
		secretAccessKey = strings.TrimSpace(doc.SecretAccessKey)
		sessionToken = strings.TrimSpace(doc.SessionToken)
	}
	if accessKeyID == "" {
		accessKeyID = strings.TrimSpace(getenv("CADTS_STORAGE_ACCESS_KEY_ID"))
	}
	if secretAccessKey == "" {
		secretAccessKey = strings.TrimSpace(getenv("CADTS_STORAGE_SECRET_ACCESS_KEY"))
	}
	if sessionToken == "" {
		sessionToken = strings.TrimSpace(getenv("CADTS_STORAGE_SESSION_TOKEN"))
	}
	if accessKeyID == "" || secretAccessKey == "" {
		return "", "", "", fmt.Errorf("S3 storage credentials require accessKeyId and secretAccessKey")
	}
	return accessKeyID, secretAccessKey, sessionToken, nil
}

// NewS3Store validates cfg and constructs an S3-compatible PayloadStore.
func NewS3Store(cfg S3Config) (*S3Store, error) {
	if strings.TrimSpace(cfg.Bucket) == "" {
		return nil, fmt.Errorf("S3 bucket is required")
	}
	if strings.TrimSpace(cfg.Endpoint) == "" {
		return nil, fmt.Errorf("S3 endpoint is required")
	}
	u, err := url.Parse(strings.TrimSpace(cfg.Endpoint))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("invalid S3 endpoint %q", cfg.Endpoint)
	}
	if strings.TrimSpace(cfg.AccessKeyID) == "" || strings.TrimSpace(cfg.SecretAccessKey) == "" {
		return nil, fmt.Errorf("S3 accessKeyId and secretAccessKey are required")
	}
	region := strings.TrimSpace(cfg.Region)
	if region == "" {
		region = "us-east-1"
	}
	client := cfg.Client
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}
	prefix := strings.Trim(strings.TrimSpace(cfg.Prefix), "/")
	return &S3Store{
		endpoint:       u,
		region:         region,
		bucket:         strings.TrimSpace(cfg.Bucket),
		prefix:         prefix,
		accessKeyID:    strings.TrimSpace(cfg.AccessKeyID),
		secretKey:      strings.TrimSpace(cfg.SecretAccessKey),
		sessionToken:   strings.TrimSpace(cfg.SessionToken),
		forcePathStyle: cfg.ForcePathStyle,
		client:         client,
	}, nil
}

func (s *S3Store) fullKey(logical string) string {
	logical = strings.TrimLeft(logical, "/")
	if s.prefix == "" {
		return logical
	}
	if logical == "" {
		return s.prefix + "/"
	}
	if strings.HasPrefix(logical, s.prefix+"/") || logical == s.prefix {
		return logical
	}
	return s.prefix + "/" + logical
}

func (s *S3Store) buildURL(key string, query url.Values) string {
	u := *s.endpoint
	basePath := strings.TrimRight(u.Path, "/")
	if s.forcePathStyle {
		if key == "" {
			u.Path = basePath + "/" + s.bucket
		} else {
			u.Path = basePath + "/" + s.bucket + "/" + strings.TrimLeft(key, "/")
		}
	} else {
		u.Host = s.bucket + "." + u.Host
		if key == "" {
			u.Path = basePath + "/"
		} else {
			u.Path = basePath + "/" + strings.TrimLeft(key, "/")
		}
	}
	if len(query) > 0 {
		u.RawQuery = encodeQuery(query)
	}
	return u.String()
}

func (s *S3Store) Put(ctx context.Context, projectID, kind, id string, data []byte) (workbench.PayloadRef, error) {
	logical, err := workbench.PayloadKey(projectID, kind, id)
	if err != nil {
		return workbench.PayloadRef{}, err
	}
	key := s.fullKey(logical)
	sum := sha256.Sum256(data)
	digest := hex.EncodeToString(sum[:])
	ref := workbench.PayloadRef{
		Key:           key,
		SizeBytes:     int64(len(data)),
		SHA256:        digest,
		FormatVersion: payloadFormatV1,
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPut, s.buildURL(key, nil), bytes.NewReader(data))
	if err != nil {
		return workbench.PayloadRef{}, err
	}
	req.ContentLength = int64(len(data))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("If-None-Match", "*")
	s.signRequest(req, digest, time.Now().UTC())

	resp, err := s.client.Do(req)
	if err != nil {
		return workbench.PayloadRef{}, err
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	_ = resp.Body.Close()

	switch resp.StatusCode {
	case http.StatusOK, http.StatusCreated, http.StatusNoContent:
		return ref, nil
	case http.StatusPreconditionFailed, http.StatusConflict:
		// Conditional create failed because key already exists; verify immutability.
		if _, err := s.Get(ctx, ref); err == nil {
			return ref, nil
		}
		return workbench.PayloadRef{}, fmt.Errorf("%w: payload %s already exists with different content", workbench.ErrConflict, key)
	default:
		return workbench.PayloadRef{}, fmt.Errorf("s3 put %s: status %d: %s", key, resp.StatusCode, strings.TrimSpace(string(body)))
	}
}

func (s *S3Store) Get(ctx context.Context, ref workbench.PayloadRef) ([]byte, error) {
	if strings.TrimSpace(ref.Key) == "" {
		return nil, workbench.InvalidErr("payload key is required")
	}
	key := s.fullKey(ref.Key)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.buildURL(key, nil), nil)
	if err != nil {
		return nil, err
	}
	s.signRequest(req, emptyPayloadSHA256, time.Now().UTC())

	resp, err := s.client.Do(req)
	if err != nil {
		return nil, err
	}
	data, readErr := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil, fmt.Errorf("%w: payload %s", workbench.ErrNotFound, ref.Key)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("s3 get %s: status %d", ref.Key, resp.StatusCode)
	}
	if readErr != nil {
		return nil, readErr
	}
	if err := workbench.VerifyPayload(ref, data); err != nil {
		return nil, err
	}
	return data, nil
}

func (s *S3Store) Delete(ctx context.Context, ref workbench.PayloadRef) error {
	if strings.TrimSpace(ref.Key) == "" {
		return nil
	}
	key := s.fullKey(ref.Key)
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, s.buildURL(key, nil), nil)
	if err != nil {
		return err
	}
	s.signRequest(req, emptyPayloadSHA256, time.Now().UTC())

	resp, err := s.client.Do(req)
	if err != nil {
		return err
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	_ = resp.Body.Close()
	if resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusNoContent || resp.StatusCode == http.StatusNotFound {
		return nil
	}
	return fmt.Errorf("s3 delete %s: status %d: %s", ref.Key, resp.StatusCode, strings.TrimSpace(string(body)))
}

type listBucketResult struct {
	IsTruncated           bool   `xml:"IsTruncated"`
	NextContinuationToken string `xml:"NextContinuationToken"`
	Contents              []struct {
		Key          string `xml:"Key"`
		Size         int64  `xml:"Size"`
		LastModified string `xml:"LastModified"`
	} `xml:"Contents"`
}

func (s *S3Store) List(ctx context.Context, prefix string) ([]workbench.PayloadObject, error) {
	fullPrefix := s.fullKey(prefix)
	var objects []workbench.PayloadObject
	token := ""
	for {
		q := url.Values{}
		q.Set("list-type", "2")
		if fullPrefix != "" {
			q.Set("prefix", fullPrefix)
		}
		if token != "" {
			q.Set("continuation-token", token)
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.buildURL("", q), nil)
		if err != nil {
			return nil, err
		}
		s.signRequest(req, emptyPayloadSHA256, time.Now().UTC())

		resp, err := s.client.Do(req)
		if err != nil {
			return nil, err
		}
		body, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if readErr != nil {
			return nil, readErr
		}
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("s3 list %q: status %d: %s", fullPrefix, resp.StatusCode, strings.TrimSpace(string(body)))
		}
		var page listBucketResult
		if err := xml.Unmarshal(body, &page); err != nil {
			return nil, fmt.Errorf("decode s3 list response: %w", err)
		}
		for _, item := range page.Contents {
			modTime, err := parseS3Time(item.LastModified)
			if err != nil {
				return nil, fmt.Errorf("parse s3 object timestamp %q: %w", item.LastModified, err)
			}
			objects = append(objects, workbench.PayloadObject{
				Key:          item.Key,
				SizeBytes:    item.Size,
				LastModified: modTime,
			})
		}
		if !page.IsTruncated || page.NextContinuationToken == "" {
			break
		}
		token = page.NextContinuationToken
	}
	slices.SortFunc(objects, func(a, b workbench.PayloadObject) int { return cmp.Compare(a.Key, b.Key) })
	return objects, nil
}

func parseS3Time(raw string) (time.Time, error) {
	if raw == "" {
		return time.Time{}, errors.New("empty LastModified")
	}
	for _, layout := range []string{time.RFC3339Nano, time.RFC3339} {
		if ts, err := time.Parse(layout, raw); err == nil {
			return ts.UTC(), nil
		}
	}
	return time.Time{}, fmt.Errorf("unrecognized timestamp format")
}

const emptyPayloadSHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

func (s *S3Store) signRequest(req *http.Request, payloadSHA256 string, now time.Time) {
	amzDate := now.UTC().Format("20060102T150405Z")
	dateStamp := amzDate[:8]
	req.Header.Set("x-amz-date", amzDate)
	req.Header.Set("x-amz-content-sha256", payloadSHA256)
	if s.sessionToken != "" {
		req.Header.Set("x-amz-security-token", s.sessionToken)
	}
	host := req.URL.Host
	if req.Host != "" {
		host = req.Host
	}

	headerMap := map[string]string{
		"host":                 host,
		"x-amz-content-sha256": payloadSHA256,
		"x-amz-date":           amzDate,
	}
	if inm := req.Header.Get("If-None-Match"); inm != "" {
		headerMap["if-none-match"] = inm
	}
	if s.sessionToken != "" {
		headerMap["x-amz-security-token"] = s.sessionToken
	}

	keys := make([]string, 0, len(headerMap))
	for k := range headerMap {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var canonHeaders strings.Builder
	for _, k := range keys {
		canonHeaders.WriteString(k)
		canonHeaders.WriteByte(':')
		canonHeaders.WriteString(strings.TrimSpace(headerMap[k]))
		canonHeaders.WriteByte('\n')
	}
	signedHeaders := strings.Join(keys, ";")

	canonURI := awsEscapePath(req.URL.Path)
	canonQuery := encodeQuery(req.URL.Query())
	canonReq := strings.Join([]string{
		req.Method,
		canonURI,
		canonQuery,
		canonHeaders.String(),
		signedHeaders,
		payloadSHA256,
	}, "\n")

	canonSum := sha256.Sum256([]byte(canonReq))
	scope := dateStamp + "/" + s.region + "/s3/aws4_request"
	stringToSign := strings.Join([]string{
		"AWS4-HMAC-SHA256",
		amzDate,
		scope,
		hex.EncodeToString(canonSum[:]),
	}, "\n")

	kDate := hmacSHA256([]byte("AWS4"+s.secretKey), []byte(dateStamp))
	kRegion := hmacSHA256(kDate, []byte(s.region))
	kService := hmacSHA256(kRegion, []byte("s3"))
	kSigning := hmacSHA256(kService, []byte("aws4_request"))
	sig := hex.EncodeToString(hmacSHA256(kSigning, []byte(stringToSign)))

	req.Header.Set("Authorization", fmt.Sprintf("AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		s.accessKeyID, scope, signedHeaders, sig))
}

func hmacSHA256(key, data []byte) []byte {
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write(data)
	return mac.Sum(nil)
}

func encodeQuery(values url.Values) string {
	if len(values) == 0 {
		return ""
	}
	keys := make([]string, 0, len(values))
	for k := range values {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var parts []string
	for _, k := range keys {
		vals := append([]string(nil), values[k]...)
		sort.Strings(vals)
		ek := awsEscapeSegment(k)
		for _, v := range vals {
			parts = append(parts, ek+"="+awsEscapeSegment(v))
		}
	}
	return strings.Join(parts, "&")
}

func awsEscapePath(path string) string {
	if path == "" {
		return "/"
	}
	segments := strings.Split(path, "/")
	for i, seg := range segments {
		segments[i] = awsEscapeSegment(seg)
	}
	return strings.Join(segments, "/")
}

func awsEscapeSegment(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') ||
			c == '-' || c == '_' || c == '.' || c == '~' {
			b.WriteByte(c)
		} else {
			fmt.Fprintf(&b, "%%%02X", c)
		}
	}
	return b.String()
}

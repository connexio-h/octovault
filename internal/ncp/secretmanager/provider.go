// Package ncpsm NCP Secret Manager 에서 시크릿 값을 읽는다.
//
// 값은 GET /api/v1/secrets/{secretId}/values 로 읽고, 응답의 data.decryptedSecretChain 에서 스테이지
// (active/previous/pending)를 고른다. 문서에 있는 스테이지별 조회 API(/{secretId}/active)는
// ocapi-kr 엔드포인트에서 404 (API Gateway errorCode 300) 가 나서 쓰지 않는다(2026-12-07 실측).
// 체인 전체를 한 번에 받으므로 캐시 키는 secretId 하나다. 스테이지만 다른 참조가 있어도 호출은 한 번이다.
package ncpsm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/octovault/octovault/internal/extsrc"
	"github.com/octovault/octovault/internal/extsrc/jsonkey"
	"github.com/octovault/octovault/internal/extsrc/ttlcache"
	ovmetrics "github.com/octovault/octovault/internal/metrics"
	"github.com/octovault/octovault/internal/ncp/signer"
)

const (
	// DefaultEndpoint 한국 리전, KMS 리전 격리 키. 새 시크릿은 격리 키로만 만들어진다.
	DefaultEndpoint = "https://ocapi-kr.ncloud.com/secretmanager"

	// StageActive, StagePrevious, StagePending 시크릿 체인의 스테이지.
	StageActive   = "active"
	StagePrevious = "previous"
	StagePending  = "pending"

	// MaxResponseBytes 응답 본문 상한. 시크릿 값 상한은 10,000 Bytes 다.
	MaxResponseBytes = 64 << 10

	// DefaultTimeout HTTP 요청 하나에 허용하는 시간.
	DefaultTimeout = 10 * time.Second
)

// secretIDPattern 경로에 그대로 넣으므로 영문자와 숫자만 받는다. 실제 ID 는 64자 hex 다.
var secretIDPattern = regexp.MustCompile(`^[A-Za-z0-9]{1,128}$`)

// Meta 조회한 값의 메타데이터.
type Meta struct {
	// Stage 응답에 쓰인 스테이지 이름(ACTIVE, PREVIOUS, PENDING).
	Stage string
}

// KeySource 요청마다 쓸 인증 키. credentials.Credentials 가 구현한다.
type KeySource interface {
	Key() (signer.Key, error)
}

// CacheOptions 조회 결과 캐시 설정.
type CacheOptions struct {
	// TTL 0 이하면 1분.
	TTL time.Duration

	// MaxEntries 0 이하면 ttlcache.DefaultMaxEntries.
	MaxEntries int
}

type Option func(*Provider)

// WithCache 캐시 설정.
func WithCache(o CacheOptions) Option {
	return func(p *Provider) {
		p.cacheOpts = o
	}
}

// WithHTTPClient HTTP 클라이언트. 기본은 DefaultTimeout 을 건 클라이언트.
func WithHTTPClient(c *http.Client) Option {
	return func(p *Provider) {
		p.http = c
	}
}

// WithClock 서명 timestamp 에 쓸 시계(테스트용).
func WithClock(now func() time.Time) Option {
	return func(p *Provider) {
		p.now = now
	}
}

type Provider struct {
	endpoint  *url.URL
	keys      KeySource
	http      *http.Client
	now       func() time.Time
	cacheOpts CacheOptions
	cache     *ttlcache.Cache[map[string]string]
}

// New endpoint 는 https URL 이어야 한다(예: DefaultEndpoint). 경로 접두사(/secretmanager)도 서명에 들어간다.
func New(endpoint string, keys KeySource, opts ...Option) (*Provider, error) {

	u, err := parseEndpoint(endpoint)
	if err != nil {

		return nil, err
	}
	if keys == nil {

		return nil, errors.New("ncp sm: key source required")
	}

	p := &Provider{
		endpoint: u,
		keys:     keys,
		http:     &http.Client{Timeout: DefaultTimeout},
		now:      time.Now,
	}
	for _, opt := range opts {
		opt(p)
	}

	ttl := p.cacheOpts.TTL
	if ttl <= 0 {

		ttl = time.Minute
	}
	p.cache = ttlcache.New(ttl,
		ttlcache.WithMaxEntries[map[string]string](p.cacheOpts.MaxEntries),
		ttlcache.WithEvictHook[map[string]string](ovmetrics.CacheEvictHook(extsrc.ProviderNcpSecretManager)))

	return p, nil
}

func parseEndpoint(endpoint string) (*url.URL, error) {

	u, err := url.Parse(strings.TrimRight(strings.TrimSpace(endpoint), "/"))
	if err != nil {

		return nil, fmt.Errorf("ncp sm: invalid endpoint %q: %w", endpoint, err)
	}
	if u.Scheme != "https" || u.Host == "" || u.RawQuery != "" || u.Fragment != "" || u.User != nil {

		return nil, fmt.Errorf("ncp sm: endpoint must be an https URL without query, fragment or credentials: %q", endpoint)
	}

	return u, nil
}

// NormalizeStage 빈 값은 active. 대소문자는 가리지 않는다.
func NormalizeStage(stage string) (string, error) {

	s := strings.ToLower(strings.TrimSpace(stage))
	switch s {
	case "":
		return StageActive, nil
	case StageActive, StagePrevious, StagePending:
		return s, nil
	}

	return "", fmt.Errorf("unsupported stage %q (want active, previous or pending)", stage)
}

// GetSecret secretID 의 stage 값. stage 가 비면 active.
func (p *Provider) GetSecret(ctx context.Context, secretID, stage string) ([]byte, Meta, error) {

	id := strings.TrimSpace(secretID)
	if !secretIDPattern.MatchString(id) {

		return nil, Meta{}, fmt.Errorf("ncp sm: invalid secret id %q (letters and digits only)", secretID)
	}

	st, err := NormalizeStage(stage)
	if err != nil {

		return nil, Meta{}, fmt.Errorf("ncp sm: %w", err)
	}

	chain, err := p.cache.Get(ctx, id, func(ctx context.Context) (map[string]string, error) {
		return p.fetch(ctx, id)
	})
	if err != nil {

		return nil, Meta{}, err
	}

	v, ok := chain[st]
	if !ok || v == "" {

		return nil, Meta{}, fmt.Errorf("ncp sm: secret %q has no %s stage value", id, st)
	}

	return []byte(v), Meta{Stage: strings.ToUpper(st)}, nil
}

type valuesResponse struct {
	Code string `json:"code"`
	Data struct {
		DecryptedSecretChain map[string]*string `json:"decryptedSecretChain"`
	} `json:"data"`
}

// fetch 응답 본문에는 평문 시크릿이 들어 있으므로, 어떤 에러 메시지에도 본문을 넣지 않는다.
func (p *Provider) fetch(ctx context.Context, id string) (map[string]string, error) {

	key, err := p.keys.Key()
	if err != nil {

		return nil, fmt.Errorf("ncp sm: %w", err)
	}

	u := *p.endpoint
	u.Path = p.endpoint.Path + "/api/v1/secrets/" + url.PathEscape(id) + "/values"

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {

		return nil, fmt.Errorf("ncp sm: build request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	signer.Sign(req, key, p.now())

	resp, err := p.http.Do(req)
	if err != nil {

		return nil, fmt.Errorf("ncp sm: get secret %q: %w", id, err)
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(io.LimitReader(resp.Body, MaxResponseBytes+1))
	if err != nil {

		return nil, fmt.Errorf("ncp sm: read response for %q: %w", id, err)
	}
	if len(body) > MaxResponseBytes {

		return nil, fmt.Errorf("ncp sm: response for %q exceeds %d bytes", id, MaxResponseBytes)
	}

	if resp.StatusCode != http.StatusOK {

		return nil, newAPIError(id, resp.StatusCode, body)
	}

	var out valuesResponse
	if err := json.Unmarshal(body, &out); err != nil {

		return nil, fmt.Errorf("ncp sm: secret %q: response is not the expected JSON", id)
	}
	if out.Code != "SUCCESS" {

		return nil, fmt.Errorf("ncp sm: secret %q: unexpected response code %q", id, out.Code)
	}

	chain := make(map[string]string, len(out.Data.DecryptedSecretChain))
	for k, v := range out.Data.DecryptedSecretChain {
		if v != nil {

			chain[strings.ToLower(k)] = *v
		}
	}

	return chain, nil
}

// ExtractJSONKey NCP 시크릿 값은 평평한 JSON key-value 다(키와 값 모두 문자열). 그래서 jsonKey 를 먼저
// 최상위 키 이름 그대로 찾는다. "db.password" 같은 키도 꺼낼 수 있어야 하기 때문이다. 없으면 다른 provider
// 와 같은 점(.) 경로 규칙으로 찾는다.
func (p *Provider) ExtractJSONKey(value []byte, jsonKey string) ([]byte, error) {

	var flat map[string]json.RawMessage
	if err := json.Unmarshal(value, &flat); err == nil {
		if raw, ok := flat[jsonKey]; ok {

			return jsonkey.Extract(wrapValue(raw), "v")
		}
	}

	return jsonkey.Extract(value, jsonKey)
}

// wrapValue raw 를 {"v": raw} 로 감싼다. 값 타입별 변환(문자열은 그대로, 그 외는 JSON)을 jsonkey 와
// 똑같이 하기 위해서다.
func wrapValue(raw json.RawMessage) []byte {

	b := make([]byte, 0, len(raw)+6)
	b = append(b, `{"v":`...)
	b = append(b, raw...)

	return append(b, '}')
}

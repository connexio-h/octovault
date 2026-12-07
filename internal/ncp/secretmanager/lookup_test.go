package ncpsm

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/octovault/octovault/internal/ncp/signer"
)

func secretsNamed(n int) []map[string]any {

	out := make([]map[string]any, 0, n)
	for i := range n {
		out = append(out, map[string]any{"secretId": fmt.Sprintf("%064x", i+1), "secretName": fmt.Sprintf("s-%d", i+1)})
	}

	return out
}

func (f *fakeNCP) countPaths(prefix string) int {

	f.mu.Lock()
	defer f.mu.Unlock()

	n := 0
	for _, p := range f.paths {
		if strings.HasPrefix(p, prefix) {

			n++
		}
	}

	return n
}

const listPath = "/secretmanager/api/v1/secrets?"

// 이름은 목록을 끝까지 읽어 ID 로 바꾼다. 목록 요청의 쿼리(pageNo)도 서명에 들어가야 통과한다.
func TestGetSecret_ByNameAcrossPages(t *testing.T) {

	f := &fakeNCP{chain: map[string]any{"active": "v"}, list: secretsNamed(45)}
	p := newTestProvider(t, f)

	v, _, err := p.GetSecret(context.Background(), "s-44", "")
	require.NoError(t, err)
	require.Equal(t, "v", string(v))
	require.Equal(t, 3, f.countPaths(listPath))
	require.Equal(t, 1, f.countPaths("/secretmanager/api/v1/secrets/"+fmt.Sprintf("%064x", 44)+"/values"))

	// 이름 맵도 캐시한다. 다른 이름을 찾아도 목록을 다시 읽지 않는다.
	_, _, err = p.GetSecret(context.Background(), "s-1", "")
	require.NoError(t, err)
	require.Equal(t, 3, f.countPaths(listPath))
}

func TestGetSecret_ByNameErrors(t *testing.T) {

	dup := append(secretsNamed(2), map[string]any{"secretId": testSecretID, "secretName": "s-1"})
	cases := []struct {
		name    string
		list    []map[string]any
		secret  string
		wantErr string
	}{
		{name: "not found", list: secretsNamed(3), secret: "nope", wantErr: `no secret named "nope"`},
		{name: "names are case-sensitive", list: secretsNamed(3), secret: "S-1", wantErr: "no secret named"},
		{name: "duplicate name", list: dup, secret: "s-1", wantErr: "more than one secret"},
		{name: "unique name next to a duplicate", list: dup, secret: "s-2"},
		{name: "too many pages", list: secretsNamed(MaxListPages*20 + 1), secret: "s-1", wantErr: "refer to secrets by id"},
	}
	for _, tc := range cases {
		f := &fakeNCP{chain: map[string]any{"active": "v"}, list: tc.list}
		p := newTestProvider(t, f)

		_, _, err := p.GetSecret(context.Background(), tc.secret, "")
		if tc.wantErr == "" {

			require.NoError(t, err, tc.name)
			continue
		}
		require.ErrorContains(t, err, tc.wantErr, tc.name)
	}
}

// 목록 조회 오류도 APIError 로 분류하고, 시크릿 ID 대신 "list secrets" 로 알린다.
func TestGetSecret_ByNameListError(t *testing.T) {

	f := &fakeNCP{}
	f.handle = func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, 401, map[string]any{"error": map[string]any{"errorCode": "210"}})
	}
	p := newTestProvider(t, f)

	_, _, err := p.GetSecret(context.Background(), "db-pass", "")
	var apiErr *APIError
	require.True(t, errors.As(err, &apiErr))
	require.Contains(t, err.Error(), "list secrets")
	require.Contains(t, err.Error(), "View/getSecretList")
}

func newTestRouter(t *testing.T, cfg RouterConfig) (*Router, map[string]*fakeNCP) {

	t.Helper()

	fakes := map[string]*fakeNCP{}
	urls := map[string]string{}
	var client *httptest.Server
	for _, n := range EndpointNames() {
		f := &fakeNCP{chain: map[string]any{"active": "from-" + n}}
		srv := httptest.NewTLSServer(f)
		t.Cleanup(srv.Close)
		fakes[n], urls[n], client = f, srv.URL+"/secretmanager", srv
	}

	// httptest 서버의 인증서는 서버마다 다르므로 검증을 끈 클라이언트를 쓴다(테스트 전용).
	hc := client.Client()
	hc.Transport.(*http.Transport).TLSClientConfig.InsecureSkipVerify = true

	r, err := newRouter(cfg, urls, staticKeys{key: signer.Key{AccessKey: testAK, SecretKey: testSK}}, WithHTTPClient(hc))
	require.NoError(t, err)

	return r, fakes
}

func TestRouter(t *testing.T) {

	ctx := context.Background()
	r, fakes := newTestRouter(t, RouterConfig{Default: "KR", Allowed: []string{"kr-global"}})
	require.Equal(t, EndpointKR, r.Default())
	require.Equal(t, []string{EndpointKR, EndpointKRGlobal}, r.Endpoints())

	v, _, err := r.GetSecret(ctx, SecretRef{Secret: testSecretID})
	require.NoError(t, err)
	require.Equal(t, "from-kr", string(v))

	v, _, err = r.GetSecret(ctx, SecretRef{Endpoint: " Kr-Global ", Secret: testSecretID})
	require.NoError(t, err)
	require.Equal(t, "from-kr-global", string(v))

	_, _, err = r.GetSecret(ctx, SecretRef{Endpoint: "jp", Secret: testSecretID})
	require.ErrorIs(t, err, ErrEndpointNotAllowed)
	require.Zero(t, fakes[EndpointJP].calls.Load())

	_, _, err = r.GetSecret(ctx, SecretRef{Endpoint: "https://evil.example", Secret: testSecretID})
	require.ErrorContains(t, err, "unknown NCP endpoint")
}

func TestNewRouter_RejectsUnknownEndpoints(t *testing.T) {

	keys := staticKeys{key: signer.Key{AccessKey: testAK, SecretKey: testSK}}

	_, err := NewRouter(RouterConfig{Default: "us"}, keys)
	require.ErrorContains(t, err, "unknown NCP endpoint")

	_, err = NewRouter(RouterConfig{Allowed: []string{"kr", "https://ocapi-kr.ncloud.com/secretmanager"}}, keys)
	require.ErrorContains(t, err, "unknown NCP endpoint")

	r, err := NewRouter(RouterConfig{}, keys)
	require.NoError(t, err)
	require.Equal(t, []string{EndpointKR}, r.Endpoints())
}

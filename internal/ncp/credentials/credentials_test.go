package credentials

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	sdkcred "github.com/NaverCloudPlatform/ncloud-sdk-go-v2/ncloud/credentials"
	"github.com/stretchr/testify/require"
)

func envOf(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func writeFile(t *testing.T, dir, name, content string) string {

	t.Helper()

	p := filepath.Join(dir, name)
	require.NoError(t, os.WriteFile(p, []byte(content), 0o600))

	return p
}

func TestNew_SelectsExactlyOneSource(t *testing.T) {

	dir := t.TempDir()
	akf := writeFile(t, dir, "ak", "AK-FILE\n")
	skf := writeFile(t, dir, "sk", "SK-FILE\n")

	cases := []struct {
		name    string
		cfg     Config
		want    Source
		wantErr string
	}{
		{name: "nothing", cfg: Config{Getenv: envOf(nil)}, wantErr: ErrNotConfigured.Error()},
		{name: "env", cfg: Config{Getenv: envOf(map[string]string{"NCLOUD_ACCESS_KEY_ID": "a", "NCLOUD_SECRET_KEY": "s"})}, want: SourceEnv},
		{name: "file", cfg: Config{AccessKeyFile: akf, SecretKeyFile: skf, Getenv: envOf(nil)}, want: SourceFile},
		{name: "env and file are ambiguous", cfg: Config{AccessKeyFile: akf, SecretKeyFile: skf,
			Getenv: envOf(map[string]string{"NCLOUD_ACCESS_KEY_ID": "a"})}, wantErr: "both environment keys and key files"},
		{name: "half a file pair", cfg: Config{AccessKeyFile: akf, Getenv: envOf(nil)}, wantErr: "both the access key file and the secret key file"},
		{name: "static keys win over pod identity", cfg: Config{Getenv: envOf(map[string]string{
			"NCLOUD_ACCESS_KEY_ID": "a", "NCLOUD_SECRET_KEY": "s", "NCLOUD_POD_IDENTITY_TOKEN_FILE": "/t"})}, want: SourceEnv},
		{name: "pod identity", cfg: Config{Getenv: envOf(map[string]string{
			"NCLOUD_POD_IDENTITY_TOKEN_FILE": "/t", "NCLOUD_POD_IDENTITY_API_ENDPOINT": "http://x"})}, want: SourcePodIdentity},
		{name: "pod identity wins over server role", cfg: Config{UseServerRole: true, Getenv: envOf(map[string]string{
			"NCLOUD_POD_IDENTITY_API_ENDPOINT": "http://x"})}, want: SourcePodIdentity},
		{name: "server role only when enabled", cfg: Config{UseServerRole: true, Getenv: envOf(nil)}, want: SourceServerRole},
	}
	for _, tc := range cases {
		c, err := New(tc.cfg)
		if tc.wantErr != "" {

			require.ErrorContains(t, err, tc.wantErr, tc.name)
			continue
		}

		require.NoError(t, err, tc.name)
		require.Equal(t, tc.want, c.Source(), tc.name)
	}
}

// Server Role 을 켜지 않으면 메타데이터 주소를 부르지 않아야 한다(AWS IMDS 와 경로가 같다).
func TestNew_DoesNotProbeMetadataUnlessEnabled(t *testing.T) {

	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		http.NotFound(w, r)
	}))
	defer srv.Close()
	t.Setenv("NCLOUD_METADATA_API_ENDPOINT", srv.URL)

	_, err := New(Config{Getenv: envOf(nil)})
	require.ErrorIs(t, err, ErrNotConfigured)
	require.Zero(t, hits.Load())
}

// 키 파일이 바뀌면(마운트한 Secret 갱신) 다음 호출부터 새 키를 쓴다.
func TestFileSource_PicksUpRotation(t *testing.T) {

	dir := t.TempDir()
	akf := writeFile(t, dir, "ak", "AK1")
	skf := writeFile(t, dir, "sk", "SK1")

	c, err := New(Config{AccessKeyFile: akf, SecretKeyFile: skf, Getenv: envOf(nil)})
	require.NoError(t, err)

	k, err := c.Key()
	require.NoError(t, err)
	require.Equal(t, "AK1", k.AccessKey)
	require.Equal(t, "SK1", k.SecretKey)

	writeFile(t, dir, "ak", "AK2")
	writeFile(t, dir, "sk", "SK2")

	k, err = c.Key()
	require.NoError(t, err)
	require.Equal(t, "AK2", k.AccessKey)
	require.Equal(t, "SK2", k.SecretKey)
}

// 시작할 때 파일이 아직 없어도, 나중에 생기면 쓸 수 있어야 한다(SDK Credentials 와 다른 점).
func TestFileSource_RecoversWhenFileAppearsLater(t *testing.T) {

	dir := t.TempDir()
	akf := filepath.Join(dir, "ak")
	skf := filepath.Join(dir, "sk")

	c, err := New(Config{AccessKeyFile: akf, SecretKeyFile: skf, Getenv: envOf(nil)})
	require.NoError(t, err)

	_, err = c.Key()
	require.Error(t, err)

	writeFile(t, dir, "ak", "AK")
	writeFile(t, dir, "sk", "SK")

	k, err := c.Key()
	require.NoError(t, err)
	require.Equal(t, "AK", k.AccessKey)
}

// 에러 메시지에 키 값이 들어가면 안 된다.
func TestFileSource_ErrorsDoNotContainKeys(t *testing.T) {

	dir := t.TempDir()
	akf := writeFile(t, dir, "ak", "AK-SECRET-VALUE")
	skf := writeFile(t, dir, "sk", "   \n")

	c, err := New(Config{AccessKeyFile: akf, SecretKeyFile: skf, Getenv: envOf(nil)})
	require.NoError(t, err)

	_, err = c.Key()
	require.ErrorContains(t, err, "is empty")
	require.NotContains(t, err.Error(), "AK-SECRET-VALUE")
}

type fakeProvider struct {
	calls  int
	values []sdkcred.Value
	errs   []error
}

func (f *fakeProvider) Name() string { return "fake" }

func (f *fakeProvider) Retrieve() (sdkcred.Value, error) {

	i := f.calls
	f.calls++
	if i < len(f.errs) && f.errs[i] != nil {

		return sdkcred.Value{}, f.errs[i]
	}

	return f.values[min(i, len(f.values)-1)], nil
}

// 만료가 있는 키는 만료 7~15분 전까지 재사용하고, 그 뒤에 갱신한다.
func TestExpiringKeys_RefreshBeforeExpiry(t *testing.T) {

	now := time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)
	fp := &fakeProvider{values: []sdkcred.Value{
		{AccessKey: "A1", SecretKey: "S1", Expiration: now.Add(time.Hour)},
		{AccessKey: "A2", SecretKey: "S2", Expiration: now.Add(2 * time.Hour)},
	}}
	c := newCredentials(SourcePodIdentity, fp)
	c.now = func() time.Time { return now }

	k, err := c.Key()
	require.NoError(t, err)
	require.Equal(t, "A1", k.AccessKey)

	now = now.Add(40 * time.Minute) // 만료 20분 전: 아직 재사용
	k, err = c.Key()
	require.NoError(t, err)
	require.Equal(t, "A1", k.AccessKey)
	require.Equal(t, 1, fp.calls)

	now = now.Add(15 * time.Minute) // 만료 5분 전: 갱신 구간을 지났다
	k, err = c.Key()
	require.NoError(t, err)
	require.Equal(t, "A2", k.AccessKey)
	require.Equal(t, 2, fp.calls)
}

// 갱신이 실패해도 받아 둔 키가 아직 유효하면 그 키를 쓰고, 만료되면 에러를 낸다.
func TestExpiringKeys_KeepValidKeyOnRefreshFailure(t *testing.T) {

	now := time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)
	boom := errors.New("exchange failed")
	fp := &fakeProvider{
		values: []sdkcred.Value{{AccessKey: "A1", SecretKey: "S1", Expiration: now.Add(time.Hour)}},
		errs:   []error{nil, boom, boom, boom},
	}
	c := newCredentials(SourcePodIdentity, fp)
	c.now = func() time.Time { return now }

	_, err := c.Key()
	require.NoError(t, err)

	now = now.Add(55 * time.Minute)
	k, err := c.Key()
	require.NoError(t, err)
	require.Equal(t, "A1", k.AccessKey)

	// RetryInterval 안에는 다시 요청하지 않는다.
	calls := fp.calls
	_, _ = c.Key()
	require.Equal(t, calls, fp.calls)

	now = now.Add(6 * time.Minute) // 만료 지남
	_, err = c.Key()
	require.ErrorIs(t, err, boom)
	require.True(t, strings.Contains(err.Error(), string(SourcePodIdentity)))
}

func TestRefreshTime_Bounds(t *testing.T) {

	now := time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)
	exp := now.Add(time.Hour)
	for range 100 {
		at := refreshTime(exp, now)
		require.False(t, at.Before(exp.Add(-RefreshWindowMax)))
		require.False(t, at.After(exp.Add(-RefreshWindowMin)))
	}

	// 남은 시간이 갱신 구간보다 짧으면 RetryInterval 뒤로 잡는다.
	require.Equal(t, now.Add(RetryInterval), refreshTime(now.Add(3*time.Minute), now))
	require.True(t, refreshTime(time.Time{}, now).IsZero())
}

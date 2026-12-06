package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/octovault/octovault/internal/extsrc/ttlcache"
	"github.com/octovault/octovault/internal/ncp/credentials"
)

func envMap(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func TestNcpSecretManagerFromEnv(t *testing.T) {

	dir := t.TempDir()
	akf := filepath.Join(dir, "ak")
	skf := filepath.Join(dir, "sk")
	require.NoError(t, os.WriteFile(akf, []byte("AK"), 0o600))
	require.NoError(t, os.WriteFile(skf, []byte("SK"), 0o600))

	cases := []struct {
		name       string
		env        map[string]string
		wantNil    bool
		wantSource credentials.Source
		wantErr    string
	}{
		{name: "disabled by default even with keys", env: map[string]string{"NCLOUD_ACCESS_KEY_ID": "a", "NCLOUD_SECRET_KEY": "s"}, wantNil: true},
		{name: "explicitly disabled", env: map[string]string{"NCP_SM_ENABLED": "false"}, wantNil: true},
		{name: "typo is an error, not silently off", env: map[string]string{"NCP_SM_ENABLED": "ture"}, wantErr: "not a boolean"},
		{name: "enabled without credentials", env: map[string]string{"NCP_SM_ENABLED": "true"}, wantErr: credentials.ErrNotConfigured.Error()},
		{name: "env keys", env: map[string]string{"NCP_SM_ENABLED": "true", "NCLOUD_ACCESS_KEY_ID": "a", "NCLOUD_SECRET_KEY": "s"}, wantSource: credentials.SourceEnv},
		{name: "key files", env: map[string]string{"NCP_SM_ENABLED": "1", "NCLOUD_ACCESS_KEY_ID_FILE": akf, "NCLOUD_SECRET_KEY_FILE": skf}, wantSource: credentials.SourceFile},
		{name: "server role opt-in", env: map[string]string{"NCP_SM_ENABLED": "true", "NCP_USE_SERVER_ROLE": "true"}, wantSource: credentials.SourceServerRole},
		{name: "bad server role flag", env: map[string]string{"NCP_SM_ENABLED": "true", "NCP_USE_SERVER_ROLE": "yes please"}, wantErr: "not a boolean"},
		{name: "http endpoint rejected", env: map[string]string{"NCP_SM_ENABLED": "true", "NCLOUD_ACCESS_KEY_ID": "a", "NCLOUD_SECRET_KEY": "s",
			"NCP_SM_ENDPOINT": "http://ocapi-kr.ncloud.com/secretmanager"}, wantErr: "https"},
	}
	for _, tc := range cases {
		p, src, err := ncpSecretManagerFromEnv(envMap(tc.env), 10)
		if tc.wantErr != "" {

			require.ErrorContains(t, err, tc.wantErr, tc.name)
			assert.Nil(t, p, tc.name)
			continue
		}

		require.NoError(t, err, tc.name)
		if tc.wantNil {

			assert.Nil(t, p, tc.name)
			continue
		}
		require.NotNil(t, p, tc.name)
		assert.Equal(t, tc.wantSource, src, tc.name)
	}
}

// nil 포인터를 인터페이스에 넣으면 nil 이 아니게 되어 컨트롤러가 NcpNotConfigured 를 못 낸다.
func TestNcpSecretsProvider_NilStaysNil(t *testing.T) {
	assert.Nil(t, ncpSecretsProvider(nil))
}

func TestCacheMaxEntriesEnv(t *testing.T) {

	const key = "OCTOVAULT_TEST_CACHE_MAX"

	t.Setenv(key, "")
	assert.Equal(t, ttlcache.DefaultMaxEntries, cacheMaxEntriesEnv(key))

	t.Setenv(key, "2e+06")
	assert.Equal(t, ttlcache.DefaultMaxEntries, cacheMaxEntriesEnv(key))

	t.Setenv(key, "500")
	assert.Equal(t, 500, cacheMaxEntriesEnv(key))

	t.Setenv(key, "999999999")
	assert.Equal(t, maxExternalCacheEntries, cacheMaxEntriesEnv(key))
}

// Package credentials NCP API 호출에 쓸 인증 키를 고르고, 만료되기 전에 갱신한다.
//
// 키 출처는 설정으로 하나만 고른다. 앞 출처가 실패했다고 다음 출처로 넘어가지 않는다. 그러면 운영자가
// 의도하지 않은 자격 증명으로 조용히 바뀔 수 있기 때문이다. 우선순위는 공식 SDK 와 같다:
//
//  1. 정적 키: 환경변수(NCLOUD_ACCESS_KEY_ID/NCLOUD_SECRET_KEY) 또는 파일(Config.AccessKeyFile/SecretKeyFile).
//     둘 다 지정하면 어느 쪽을 쓸지 모호하므로 에러다.
//  2. NKS Pod Identity: 웹훅이 NCLOUD_POD_IDENTITY_TOKEN_FILE / NCLOUD_POD_IDENTITY_API_ENDPOINT 를 주입한 경우.
//  3. Server Role: Config.UseServerRole 일 때만. 메타데이터 주소와 경로
//     (169.254.169.254/latest/meta-data/iam/security-credentials)가 AWS EC2 IMDS 와 같아서, 기본으로 켜면
//     EKS 노드의 AWS 키를 NCP 키로 착각해 쓸 수 있다.
//
// 공식 SDK 의 DefaultCredentialsChain 은 Server Role 을 항상 시도하므로 쓰지 않는다. SDK 의 Credentials 도
// 쓰지 않는다. 외부 패키지에서 만든 provider 는 처음 조회에 실패하면 다시 시도하지 않기 때문이다
// (예: 시작할 때 아직 마운트되지 않은 키 파일).
package credentials

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"sync"
	"time"

	sdkcred "github.com/NaverCloudPlatform/ncloud-sdk-go-v2/ncloud/credentials"
	"github.com/NaverCloudPlatform/ncloud-sdk-go-v2/ncloud/metadata"

	"github.com/octovault/octovault/internal/ncp/signer"
)

const (
	// RefreshWindowMin, RefreshWindowMax 만료가 있는 키를 만료 몇 분 전에 갱신할지. 같은 키를 받는
	// 여러 클라이언트의 갱신이 한꺼번에 몰리지 않도록 이 사이에서 무작위로 고른다(SDK 와 같은 값).
	RefreshWindowMin = 7 * time.Minute
	RefreshWindowMax = 15 * time.Minute

	// RetryInterval 갱신에 실패했을 때, 아직 유효한 키를 쓰면서 다시 시도할 간격.
	RetryInterval = time.Minute
)

// Source 키 출처.
type Source string

const (
	SourceEnv         Source = "Env"
	SourceFile        Source = "File"
	SourcePodIdentity Source = "PodIdentity"
	SourceServerRole  Source = "ServerRole"
)

// ErrNotConfigured 어떤 출처도 설정되지 않았다.
var ErrNotConfigured = errors.New("ncp credentials not configured")

// Config 키 출처 설정.
type Config struct {
	// AccessKeyFile, SecretKeyFile 정적 키 파일 경로. Secret 을 볼륨으로 마운트하면 Secret 이 바뀔 때
	// kubelet 이 파일도 바꾸므로 재시작 없이 키를 교체할 수 있다(subPath 마운트는 갱신되지 않는다).
	AccessKeyFile string
	SecretKeyFile string

	// UseServerRole 다른 출처가 없을 때 VPC 서버의 Server Role(메타데이터 API)을 쓴다.
	UseServerRole bool

	// Getenv 테스트용. nil 이면 os.Getenv.
	Getenv func(string) string
}

// New 설정에 맞는 출처 하나를 골라 Credentials 를 만든다. 아무것도 설정되지 않았으면 ErrNotConfigured.
func New(cfg Config) (*Credentials, error) {

	getenv := cfg.Getenv
	if getenv == nil {

		getenv = os.Getenv
	}

	envSet := getenv("NCLOUD_ACCESS_KEY_ID") != "" || getenv("NCLOUD_ACCESS_KEY") != "" ||
		getenv("NCLOUD_SECRET_KEY") != "" || getenv("NCLOUD_SECRET_ACCESS_KEY") != ""
	fileSet := cfg.AccessKeyFile != "" || cfg.SecretKeyFile != ""
	podSet := getenv("NCLOUD_POD_IDENTITY_TOKEN_FILE") != "" || getenv("NCLOUD_POD_IDENTITY_API_ENDPOINT") != ""

	switch {
	case envSet && fileSet:
		return nil, errors.New("ncp credentials: both environment keys and key files are set; use one")
	case fileSet:
		if cfg.AccessKeyFile == "" || cfg.SecretKeyFile == "" {

			return nil, errors.New("ncp credentials: both the access key file and the secret key file are required")
		}

		return newCredentials(SourceFile, &FileProvider{AccessKeyFile: cfg.AccessKeyFile, SecretKeyFile: cfg.SecretKeyFile}), nil
	case envSet:
		return newCredentials(SourceEnv, &envProvider{getenv: getenv}), nil
	case podSet:
		return newCredentials(SourcePodIdentity, &sdkcred.PodIdentityProvider{
			TokenFile:   getenv("NCLOUD_POD_IDENTITY_TOKEN_FILE"),
			APIEndpoint: getenv("NCLOUD_POD_IDENTITY_API_ENDPOINT"),
		}), nil
	case cfg.UseServerRole:
		return newCredentials(SourceServerRole, &sdkcred.ServerRoleProvider{ApiClient: metadata.NewApiClient()}), nil
	}

	return nil, ErrNotConfigured
}

// Credentials 고른 출처에서 키를 받아 두고, 만료가 있는 키는 만료 전에 갱신한다.
// 만료가 없는 정적 키(Env, File)는 부를 때마다 다시 읽는다. 파일이 바뀌면 바로 반영된다.
type Credentials struct {
	source   Source
	provider sdkcred.Provider
	now      func() time.Time

	mu        sync.Mutex
	value     sdkcred.Value
	refreshAt time.Time
}

func newCredentials(source Source, p sdkcred.Provider) *Credentials {
	return &Credentials{source: source, provider: p, now: time.Now}
}

// Source 고른 출처.
func (c *Credentials) Source() Source {
	return c.source
}

// Key 지금 쓸 키. 갱신에 실패해도 받아 둔 키가 아직 유효하면 그 키를 쓴다.
func (c *Credentials) Key() (signer.Key, error) {

	c.mu.Lock()
	defer c.mu.Unlock()

	now := c.now()
	if c.hasValue() && !c.needsRefresh(now) {

		return c.key(), nil
	}

	v, err := c.provider.Retrieve()
	if err == nil && (v.AccessKey == "" || v.SecretKey == "") {

		err = errors.New("empty access key or secret key")
	}
	if err != nil {
		if c.hasValue() && !c.expired(now) {

			c.refreshAt = now.Add(RetryInterval)
			return c.key(), nil
		}

		return signer.Key{}, fmt.Errorf("ncp credentials (%s): %w", c.source, err)
	}

	c.value = v
	c.refreshAt = refreshTime(v.Expiration, now)

	return c.key(), nil
}

func (c *Credentials) hasValue() bool {
	return c.value.AccessKey != "" && c.value.SecretKey != ""
}

func (c *Credentials) key() signer.Key {
	return signer.Key{AccessKey: c.value.AccessKey, SecretKey: c.value.SecretKey}
}

// needsRefresh 만료가 없는 키는 매번 다시 읽는다(로컬 조회라 비용이 작다).
func (c *Credentials) needsRefresh(now time.Time) bool {
	if c.value.Expiration.IsZero() {

		return true
	}

	return !now.Before(c.refreshAt) || c.expired(now)
}

func (c *Credentials) expired(now time.Time) bool {
	return !c.value.Expiration.IsZero() && !now.Before(c.value.Expiration)
}

// refreshTime 만료 RefreshWindowMin~Max 전 중 무작위 시각. 남은 시간이 그보다 짧은 키를 받아도
// 곧바로 다시 요청하지 않도록 최소 RetryInterval 뒤로 잡는다.
func refreshTime(exp, now time.Time) time.Time {
	if exp.IsZero() {

		return time.Time{}
	}

	window := RefreshWindowMin + rand.N(RefreshWindowMax-RefreshWindowMin)
	at := exp.Add(-window)
	if floor := now.Add(RetryInterval); at.Before(floor) {

		return floor
	}

	return at
}

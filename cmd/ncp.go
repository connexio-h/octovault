package main

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/octovault/octovault/internal/controller"
	"github.com/octovault/octovault/internal/ncp/credentials"
	ncpsm "github.com/octovault/octovault/internal/ncp/secretmanager"
)

// ncpSecretManagerFromEnv NCP Secret Manager provider 를 환경변수로 만든다.
//
//	NCP_SM_ENABLED          true 일 때만 만든다. 아니면 nil, nil (NCP 로 가는 요청이 전혀 없다).
//	NCP_SM_ENDPOINT         기본 ncpsm.DefaultEndpoint (한국 리전, KMS 리전 격리 키).
//	NCP_SM_TTL              조회 결과 캐시 TTL. 기본 1m.
//	NCLOUD_ACCESS_KEY_ID / NCLOUD_SECRET_KEY            정적 키(환경변수).
//	NCLOUD_ACCESS_KEY_ID_FILE / NCLOUD_SECRET_KEY_FILE  정적 키(마운트한 파일). 재시작 없이 교체할 수 있다.
//	NCP_USE_SERVER_ROLE     true 면 다른 출처가 없을 때 Server Role 을 쓴다.
//
// Pod Identity 는 웹훅이 주입한 환경변수로 알아챈다. 출처 선택 규칙은 internal/ncp/credentials 참고.
func ncpSecretManagerFromEnv(getenv func(string) string, cacheMax int) (*ncpsm.Provider, credentials.Source, error) {

	enabled, err := boolEnv(getenv, "NCP_SM_ENABLED")
	if err != nil || !enabled {

		return nil, "", err
	}

	useServerRole, err := boolEnv(getenv, "NCP_USE_SERVER_ROLE")
	if err != nil {

		return nil, "", err
	}

	creds, err := credentials.New(credentials.Config{
		AccessKeyFile: strings.TrimSpace(getenv("NCLOUD_ACCESS_KEY_ID_FILE")),
		SecretKeyFile: strings.TrimSpace(getenv("NCLOUD_SECRET_KEY_FILE")),
		UseServerRole: useServerRole,
		Getenv:        getenv,
	})
	if err != nil {

		return nil, "", err
	}

	p, err := ncpsm.New(ncpEndpoint(getenv), creds, ncpsm.WithCache(ncpsm.CacheOptions{
		TTL:        controller.ParseDurationOr(getenv("NCP_SM_TTL"), time.Minute),
		MaxEntries: cacheMax,
	}))
	if err != nil {

		return nil, "", err
	}

	return p, creds.Source(), nil
}

// ncpEndpoint NCP_SM_ENDPOINT, 비어 있으면 ncpsm.DefaultEndpoint.
func ncpEndpoint(getenv func(string) string) string {
	if v := strings.TrimSpace(getenv("NCP_SM_ENDPOINT")); v != "" {

		return v
	}

	return ncpsm.DefaultEndpoint
}

// boolEnv 비어 있으면 false. 값이 있는데 bool 이 아니면 에러다. 켜려던 기능이 오타 때문에 조용히
// 꺼지면 안 되기 때문이다.
func boolEnv(getenv func(string) string, key string) (bool, error) {

	v := strings.TrimSpace(getenv(key))
	if v == "" {

		return false, nil
	}

	b, err := strconv.ParseBool(v)
	if err != nil {

		return false, fmt.Errorf("%s=%q is not a boolean", key, v)
	}

	return b, nil
}

// ncpSecretsProvider nil *ncpsm.Provider 를 인터페이스에 그대로 넣으면 nil 이 아닌 인터페이스가 되어
// 컨트롤러의 "설정되지 않음" 확인(r.NcpSM == nil)을 지나친다. 그래서 nil 이면 nil 인터페이스를 돌려준다.
func ncpSecretsProvider(p *ncpsm.Provider) controller.NcpSecretsProvider {
	if p == nil {

		return nil
	}

	return p
}

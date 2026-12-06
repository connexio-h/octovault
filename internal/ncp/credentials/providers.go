package credentials

import (
	"errors"
	"fmt"
	"os"
	"strings"

	sdkcred "github.com/NaverCloudPlatform/ncloud-sdk-go-v2/ncloud/credentials"
)

// FileProvider 파일에서 정적 키를 읽는다. 부를 때마다 다시 읽는다.
// 에러 메시지에는 경로만 넣고 파일 내용은 넣지 않는다.
type FileProvider struct {
	AccessKeyFile string
	SecretKeyFile string
}

func (p *FileProvider) Name() string {
	return string(SourceFile)
}

func (p *FileProvider) Retrieve() (sdkcred.Value, error) {

	ak, err := readKeyFile(p.AccessKeyFile)
	if err != nil {

		return sdkcred.Value{}, err
	}

	sk, err := readKeyFile(p.SecretKeyFile)
	if err != nil {

		return sdkcred.Value{}, err
	}

	return sdkcred.Value{AccessKey: ak, SecretKey: sk}, nil
}

func readKeyFile(path string) (string, error) {

	b, err := os.ReadFile(path)
	if err != nil {

		// *fs.PathError 라 메시지에는 경로와 원인만 들어간다.
		return "", fmt.Errorf("read key file: %w", err)
	}

	v := strings.TrimSpace(string(b))
	if v == "" {

		return "", fmt.Errorf("key file %s is empty", path)
	}

	return v, nil
}

// envProvider SDK 의 EnvProvider 와 같은 환경변수를 읽는다. 테스트에서 환경을 바꿀 수 있도록 getenv 를 받는다.
type envProvider struct {
	getenv func(string) string
}

func (p *envProvider) Name() string {
	return string(SourceEnv)
}

func (p *envProvider) Retrieve() (sdkcred.Value, error) {

	ak := firstNonEmpty(p.getenv("NCLOUD_ACCESS_KEY_ID"), p.getenv("NCLOUD_ACCESS_KEY"))
	sk := firstNonEmpty(p.getenv("NCLOUD_SECRET_KEY"), p.getenv("NCLOUD_SECRET_ACCESS_KEY"))
	if ak == "" {

		return sdkcred.Value{}, errors.New("NCLOUD_ACCESS_KEY_ID (or NCLOUD_ACCESS_KEY) is not set")
	}
	if sk == "" {

		return sdkcred.Value{}, errors.New("NCLOUD_SECRET_KEY (or NCLOUD_SECRET_ACCESS_KEY) is not set")
	}

	return sdkcred.Value{AccessKey: ak, SecretKey: sk}, nil
}

func firstNonEmpty(vs ...string) string {
	for _, v := range vs {
		if v != "" {

			return v
		}
	}

	return ""
}

package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

// ExternalCacheEvictionsTotal 외부 시크릿 소스(AWS, NCP 등) 조회 캐시가 크기 한도 때문에 밀어낸 항목 수.
// provider 라벨은 ExternalRefStatus.Provider 와 같은 값을 쓴다(예: AwsSecretsManager, AwsParameterStore).
// 계속 늘어나면 서로 다른 참조 수가 그 provider 의 캐시 한도를 넘었다는 뜻이다.
// AWSCacheEvictionsTotal 은 기존 대시보드·알림 호환을 위해 함께 기록한다.
var ExternalCacheEvictionsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
	Name: "octovault_external_cache_evictions_total",
	Help: "Entries evicted from an external secret source lookup cache because it was full.",
}, []string{"provider"})

func init() {

	metrics.Registry.MustRegister(ExternalCacheEvictionsTotal)
}

// RecordCacheEvictions 캐시에서 밀려난 항목 수를 provider 별로 기록한다.
// aws 가 true 면 이전 지표(octovault_aws_cache_evictions_total)에도 기록한다.
func RecordCacheEvictions(provider string, n int, aws bool) {

	ExternalCacheEvictionsTotal.WithLabelValues(provider).Add(float64(n))
	if aws {

		AWSCacheEvictionsTotal.WithLabelValues(provider).Add(float64(n))
	}
}

package controller

import (
	"sync"
	"time"

	"golang.org/x/time/rate"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// ErrorRetryBaseInterval reconcile 이 에러를 돌려줬을 때 처음 다시 시도하기까지의 시간.
// 같은 객체에서 실패가 이어지면 두 배씩 늘린다(newRateLimiter).
//
// controller-runtime 기본값(5ms 부터)으로 두면 처음 몇 초 사이에 reconcile(과 그 안의 GitHub/AWS 호출)이
// 수십 번 돈다. 일시적 오류(conflict, 5xx, 타임아웃)는 대부분 몇 초 안에 풀리므로 몇 초에서 시작한다.
const ErrorRetryBaseInterval = 5 * time.Second

// newRateLimiter 에러로 끝난 reconcile 의 재시도 간격. 객체마다 ErrorRetryBaseInterval 에서 시작해 두 배씩
// 늘리되 그 객체의 poll 주기(maxDelayOf)를 넘지 않는다. 오래 가는 장애가 poll 보다 많은 외부 호출을 만들지 않게
// 한다. poll 주기는 객체마다 다르므로(spec.pollInterval) 상한도 객체마다 정한다.
// 전체 재시도 속도는 controller-runtime 기본과 같은 bucket(10 qps, burst 100)으로 함께 제한한다.
func newRateLimiter(maxDelayOf func(reconcile.Request) time.Duration) workqueue.TypedRateLimiter[reconcile.Request] {

	return workqueue.NewTypedMaxOfRateLimiter(
		&perItemCappedBackoff{base: ErrorRetryBaseInterval, maxDelayOf: maxDelayOf, failures: map[reconcile.Request]int{}},
		&workqueue.TypedBucketRateLimiter[reconcile.Request]{Limiter: rate.NewLimiter(rate.Limit(10), 100)},
	)
}

// workers 컨트롤러의 동시 reconcile 수(MaxConcurrentReconciles). 0 이하(설정하지 않음)면 1 이다.
func workers(n int) int {
	if n > 0 {

		return n
	}

	return 1
}

// perItemCappedBackoff workqueue 의 지수 백오프와 같지만 상한을 객체마다 maxDelayOf 로 정한다.
type perItemCappedBackoff struct {
	base       time.Duration
	maxDelayOf func(reconcile.Request) time.Duration

	mu       sync.Mutex
	failures map[reconcile.Request]int
}

func (b *perItemCappedBackoff) When(item reconcile.Request) time.Duration {

	b.mu.Lock()
	n := b.failures[item]
	b.failures[item] = n + 1
	b.mu.Unlock()

	limit := max(b.maxDelayOf(item), b.base)

	// base<<n 이 넘치기 전에 상한에서 멈춘다.
	d := b.base
	for range n {
		if d >= limit {

			break
		}
		d *= 2
	}

	return min(d, limit)
}

func (b *perItemCappedBackoff) Forget(item reconcile.Request) {

	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.failures, item)
}

func (b *perItemCappedBackoff) NumRequeues(item reconcile.Request) int {

	b.mu.Lock()
	defer b.mu.Unlock()

	return b.failures[item]
}

// PollJitterFactor 다음 reconcile 까지의 시간에 더하는 무작위 비율의 상한(0~10%).
//
// 재시작이나 리더 교체 직후에는 모든 객체를 몇 초 안에 한꺼번에 reconcile 한다. 그 뒤로 정확히 같은 주기로
// 다시 보면 같은 PAT 를 쓰는 OctoVault 들이 매 주기 같은 순간에 GitHub 와 외부 소스를 부르고, 그 버스트가
// GitHub 의 secondary rate limit 을 부른다. 주기마다 조금씩 어긋나게 해 호출을 퍼뜨린다(Flux 의 interval jitter 와
// 같은 방법). 더하기만 하므로 rate limit 리셋 시각보다 일찍 다시 부르지 않는다.
const PollJitterFactor = 0.1

// jittered d 에 0 이상 PollJitterFactor*d 미만의 무작위 시간을 더한다. 0 이하는 그대로 둔다(다시 보지 않음).
func jittered(d time.Duration) time.Duration {
	if d <= 0 {

		return d
	}

	return wait.Jitter(d, PollJitterFactor)
}

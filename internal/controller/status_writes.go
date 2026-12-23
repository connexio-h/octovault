package controller

import (
	"context"
	"errors"
	"fmt"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	ctrl "sigs.k8s.io/controller-runtime"
)

// passOutcome settle 이 이번 회차의 끝을 상태에 반영하는 방법(statusRules.pass).
type passOutcome struct {
	// record 결과가 있는 회차: 성공이면 nil, 실패면 그 실패.
	record func(*syncFailure)

	// discard 결과가 없는 회차(silentRetry, 취소): 이번 회차가 메모리에서 바꾼 상태를 읽었을 때로 되돌린다.
	discard func()
}

// settle reconcile 의 결과를 controller-runtime 에 돌려줄 결과로 바꾸고, 이번 회차의 끝을 상태에 반영한다(o).
// 성공이면 o.record(nil), 실패면 o.record(그 실패)다. syncFailure 가 아닌 에러도 일시적 실패
// (unclassifiedFailure)로 남긴다. 조용히 다시 시도할 에러(silentRetry)와 취소(종료 중)는 결과가 없는 회차라
// o.discard 로 상태를 읽었을 때 그대로 둔다. 그 회차가 실패 전에 상태를 계산해 두었어도(예: 대상을 적용한 뒤 정리
// 단계의 conflict) 기록하지 않는다. 기록하면 아직 끝나지 않은 동기화를 Synced 로 알리고 이벤트를 남긴다.
//
// 실패는 시도마다 한 번 로그로 남긴다. 일시적 실패는 err 로 돌려주므로 controller-runtime 이 남기고,
// TerminalError 는 err 를 돌려주지 않으므로 여기서 남긴다. 그 밖의 곳(헬퍼, sync)에서는 실패를 로그로
// 남기지 않는다. 남기면 같은 실패가 두 번 찍힌다.
//
// TerminalError 를 controller-runtime 에 그대로 돌려주지 않는다. 그러면 RequeueAfter 까지 버려져 객체가
// 바뀌기 전에는 다시 보지 않는다. 이 실패들은 대부분 Git 의 values.yaml, 외부 시크릿, RBAC 처럼 객체 밖에서
// 고쳐지므로 poll 주기로 다시 봐야 한다. 그래서 TerminalError 는 "백오프로 재시도하지 않는다"는 표시로만 쓰고
// 여기서 poll 요청으로 바꾼다.
func settle(ctx context.Context, res ctrl.Result, err error, poll time.Duration, o passOutcome) (ctrl.Result, error) {

	var f *syncFailure
	var silent silentRetry
	switch {
	case errors.As(err, &silent), errors.Is(err, context.Canceled):
		o.discard()
	case err == nil:
		o.record(nil)
	case errors.As(err, &f):
		o.record(f)
	default:
		o.record(unclassifiedFailure(err))
	}

	if silent.after > 0 {

		retryAfter := jittered(silent.after)
		logf.FromContext(ctx).V(1).Info("not synced yet; retrying shortly", "cause", silent.Error(), "retryAfter", retryAfter)

		return ctrl.Result{RequeueAfter: retryAfter}, nil
	}

	if !errors.Is(err, reconcile.TerminalError(nil)) {
		if err == nil {

			res.RequeueAfter = jittered(res.RequeueAfter)
		}

		return res, err
	}

	retryAfter := poll
	if f != nil && f.retryAfter > 0 {

		retryAfter = f.retryAfter
	}

	retryAfter = jittered(retryAfter)

	logf.FromContext(ctx).Error(err, "sync failed; retrying later", "retryAfter", retryAfter)

	return ctrl.Result{RequeueAfter: retryAfter}, nil
}

// patchStatus status 서브리소스에 before 와의 차이만 merge patch 로 쓴다. resourceVersion 을 함께 보내
// (optimistic lock) 그사이 객체가 바뀌었으면 conflict 로 실패한다. 오래된 캐시로 계산한 상태가 더 새 상태를
// 덮지 않게 하고, 실제로 바뀌지 않은 상태에 대해 이벤트를 남기지 않게 한다.
func patchStatus(ctx context.Context, c client.Client, before, obj client.Object) error {
	if err := c.Status().Patch(ctx, obj,
		client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{})); err != nil {

		return fmt.Errorf("failed to update status: %w", err)
	}

	return nil
}

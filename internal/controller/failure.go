package controller

import (
	"context"
	"errors"
	"net"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	octovaultv1alpha1 "github.com/octovault/octovault/api/v1alpha1"
	"github.com/octovault/octovault/internal/apierr"
)

// syncFailure 상태(Ready=False)에 기록할 실패. reconcile 이 끝날 때 settle 이 상태에 반영한다.
//
// 재시도 방식은 감싸는 방법으로 정한다.
//   - reconcile.TerminalError 로 감싸면(permanentFailure): 다시 시도해도 결과가 같다. 백오프로 다시 시도하지
//     않고 poll 주기(retryAfter 가 있으면 그 시간) 뒤에 다시 본다.
//   - 그대로 돌려주면: 일시적 실패다. rate limiter 가 정한 간격으로 다시 시도한다.
//
// msg 와 err 의 규칙: msg 는 status 문구 그대로다. 원인을 알리면 status 에 써도 되는 형태(apierr 요약, API 서버의
// 거부 사유, kubeCause)로 msg 에 이미 담는다. err 는 그 원인이고, status 에서 뺀 원본(접속 주소, RequestID 등)은
// apierr.Error 로 감싸 둔다. Error() 는 msg 에 그 원본(apierr.Detail)만 한 번 덧붙인다.
type syncFailure struct {
	reason string
	msg    string

	// retryAfter 0 보다 크면 poll 주기 대신 이 시간 뒤에 다시 본다(예: GitHub rate limit 리셋 시각).
	retryAfter time.Duration

	// err 실패의 원인. errors.Is/As 로 원인을 볼 수 있게 하고, status 에서 뺀 원본(apierr.Detail)을 로그에 남긴다.
	err error

	// temporary 다시 시도하면 풀릴 수 있는 실패(rate limit, 네트워크, 5xx, 클러스터 상태). 대상은 마지막으로
	// 동기화한 그대로이고 지금 확인하지 못했을 뿐이므로 Ready=Unknown 으로 남기고 phase 는 바꾸지 않는다.
	// 그 밖의 실패는 사용자가 고쳐야 하므로 Ready=False, phase Failed 다.
	temporary bool
}

// readyStatus 이 실패를 Ready condition 에 남길 값.
func (f *syncFailure) readyStatus() metav1.ConditionStatus {
	if f.temporary {

		return metav1.ConditionUnknown
	}

	return metav1.ConditionFalse
}

// Error 로그용 문자열 "reason: msg (cause: 원본)". msg 가 원인을 이미 담으므로 err 를 다시 붙이지 않는다. status
// 문구에서 빠진 원본(접속 주소, RequestID 등, apierr.Detail)만 덧붙여 로그로 원인을 찾을 수 있게 한다.
func (f *syncFailure) Error() string {

	s := f.reason + ": " + f.msg
	if detail := apierr.Detail(f.err); detail != "" {

		s += " (cause: " + detail + ")"
	}

	return s
}

func (f *syncFailure) Unwrap() error { return f.err }

// permanentFailure 재시도해도 결과가 같은 실패. 상태에 남기고 poll 주기에 다시 본다.
func permanentFailure(reason, msg string) error {

	return reconcile.TerminalError(&syncFailure{reason: reason, msg: msg})
}

// rateLimited GitHub rate limit. 권한이나 입력의 문제가 아니고, 다시 찔러보면 한도만 더 쓰고 secondary rate limit
// 까지 부르므로 백오프로 재시도하지 않고 GitHub 이 알려준 리셋 시각(after)에 다시 본다. 대상은 마지막으로
// 동기화한 그대로이므로 일시적 실패다(Ready=Unknown).
func rateLimited(msg string, err error, after time.Duration) error {

	return reconcile.TerminalError(&syncFailure{reason: octovaultv1alpha1.ReasonRateLimited, msg: msg,
		retryAfter: after, err: err, temporary: true})
}

// tokenBusy GitHub 요청을 같은 토큰의 차례를 기다리다 보내지 않았다(github.ErrTokenBusy). 상태를 바꾸지 않고
// ErrorRetryBaseInterval 뒤에 다시 본다.
//
// RateLimited 가 아니다. rateLimited 는 GitHub 가 이 토큰을 제한했다는 판정이고 리셋 시각까지 기다리지만, 이것은
// 이 컨트롤러 안의 차례 기다림이라 GitHub 와 대상에 대해 알게 된 것이 없다. 실패로 기록하면 같은 토큰을 쓰는 객체가
// 몰릴 때마다 Ready 가 True 와 Unknown 을 오가고 Warning 이벤트가 쌓인다. 대상은 마지막으로 동기화한 그대로이므로
// 지금 status 가 여전히 맞다. 백오프로 늘리지도 않는다. 줄은 몇 초 안에 줄어들고, 기다리는 동안 GitHub 를 부르지
// 않으므로 빨리 다시 봐도 한도를 쓰지 않는다. 계속 밀리는지는 octovault_github_requests_suppressed_total
// {reason="token_busy"} 로 본다.
func tokenBusy(err error) error {

	return silentRetry{err: err, after: ErrorRetryBaseInterval}
}

// externalFailure 외부 API(GitHub, AWS, NCP) 조회의 실패. apierr 가 일시적이라고 분류한 것(네트워크, 타임아웃,
// 408, 429, 5xx, throttling)만 일시적 실패다. 그 밖의 것(없는 시크릿, 권한, 잘못된 응답)은 고쳐야 풀린다.
func externalFailure(reason, msg string, err error) *syncFailure {

	return &syncFailure{reason: reason, msg: msg, err: err, temporary: apierr.IsTemporary(err)}
}

// silentRetry 상태를 바꾸지 않고 다시 시도할 에러(tolerateTargetConflict, tokenBusy). settle 이 그 회차의 상태를
// 읽었을 때로 되돌린다(passOutcome.discard).
//
// after 가 0 이면 에러로 돌려 rate limiter 간격으로 다시 시도한다. 0 보다 크면 에러로 돌려주지 않고 그 시간 뒤에
// 다시 본다(백오프로 늘리지 않고 에러 로그도 남기지 않는다).
type silentRetry struct {
	err   error
	after time.Duration
}

func (s silentRetry) Error() string { return s.err.Error() }

func (s silentRetry) Unwrap() error { return s.err }

// unclassifiedFailure syncFailure 가 아닌 에러를 상태에 남길 실패로 바꾼다. 남기지 않으면 status 는 이전
// 결과(예: Ready=True)를 그대로 보여 주고, 실패는 로그에만 남는다.
func unclassifiedFailure(err error) *syncFailure {

	cause := kubeCause(err)

	return &syncFailure{reason: octovaultv1alpha1.ReasonReconcileError, msg: cause.Error(), temporary: true, err: cause}
}

// kubeFailure Kubernetes API 호출의 실패를 분류한다. 대상 쓰기와 이전 대상 정리가 같은 규칙을 쓴다.
// 같은 요청을 다시 보내도 API 서버가 같은 이유로 거부하는 에러(isPermanentAPIError)는 영구 실패다. 상태에 남기고
// poll 주기에 다시 본다. 그 밖의 것(conflict, 403, 429, 5xx, timeout)은 일시적 실패다. Ready=Unknown 으로 남기고
// 백오프로 다시 시도한다.
//
// msg 는 호출자가 kubeCause(err) 의 문구로 만든다. err 는 kubeCause 를 거친 원인이다(원본은 apierr.Detail 로 로그에 남는다).
func kubeFailure(reason, msg string, err error) error {

	f := &syncFailure{reason: reason, msg: msg, err: err}
	if isPermanentAPIError(err) {

		return reconcile.TerminalError(f)
	}

	f.temporary = true

	return f
}

// kubeCause Kubernetes API 에러를 status 에 써도 되는 에러로 바꾼다. 문구(Error())는 시도마다 같아야 한다(같으면
// status 를 다시 쓰지 않는다). API 서버가 돌려준 에러(APIStatus)는 객체 이름과 사유만 담으므로 그대로 둔다. 요청을
// 보내지 못한 에러는 접속 주소가 들어 있으므로 요약으로 바꾸고, 다른 외부 API 처럼 원본을 apierr.Error 에 담아
// 로그(apierr.Detail)와 errors.Is/As 에 남긴다.
func kubeCause(err error) error {

	// APIStatus 는 error 를 포함하지 않는 인터페이스라 errors.AsType 으로 꺼낼 수 없다.
	var status apierrors.APIStatus
	_, network := errors.AsType[net.Error](err)
	if !errors.As(err, &status) && (network || errors.Is(err, context.DeadlineExceeded)) {

		return apierr.Temporary("kubernetes API request failed: "+apierr.Transport(err).Error(), err)
	}

	return err
}

// isPermanentAPIError 같은 요청을 다시 보내도 API 서버가 같은 이유로 거부하는 에러인지. 거부 이유가
// 요청한 객체 자체에 있어(Invalid, BadRequest, 크기 초과) values.yaml 을 고쳐야만 풀리는 경우다.
//
// Forbidden 은 넣지 않는다. 403 은 객체가 아니라 클러스터 상태에 달려 있다: RBAC 거부뿐 아니라
// ResourceQuota 초과/상태 미확정, 네임스페이스가 아직 요청을 받을 준비가 안 된 경우도 403 이고, 이들은
// 이벤트 없이 저절로 풀린다. RBAC 을 고쳐도 이 OctoVault 에 이벤트가 오지 않는다. poll 주기로 물러나면
// 원인이 사라진 뒤에도 최대 한 주기 동안 대상이 없거나 낡은 채로 남으므로, 일시적 에러처럼 백오프로 다시 시도한다.
func isPermanentAPIError(err error) bool {

	return apierrors.IsInvalid(err) ||
		apierrors.IsBadRequest(err) ||
		apierrors.IsRequestEntityTooLargeError(err)
}

// onlyConflicts err 의 원인이 모두 conflict 인지. 감싼 에러(%w, syncFailure, silentRetry)를 따라 내려가고, 여러
// 쓰기의 실패를 묶은 에러(errors.Join)는 하나라도 다른 실패가 있으면 false 다. 그 실패까지 조용히 다시 시도하면 상태에
// 드러나지 않는다. apierrors.IsConflict 는 에러 트리에서 처음 찾은 API 에러만 보므로 묶은 순서에 따라 답이 달라진다.
func onlyConflicts(err error) bool {

	for err != nil {
		if joined, ok := err.(interface{ Unwrap() []error }); ok {

			errs := joined.Unwrap()
			for _, e := range errs {
				if !onlyConflicts(e) {

					return false
				}
			}

			return len(errs) > 0
		}

		if _, ok := err.(apierrors.APIStatus); ok {

			return apierrors.IsConflict(err)
		}

		err = errors.Unwrap(err)
	}

	return false
}

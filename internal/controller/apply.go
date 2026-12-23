package controller

import (
	"context"
	"errors"
	"fmt"
	"strings"

	octovaultv1alpha1 "github.com/octovault/octovault/api/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// errTargetNotOwned 같은 이름의 ConfigMap/Secret 이 이미 있지만 이 OctoVault 가 소유하지 않은 경우.
// 덮어쓰면 OctoVault 생성 권한만으로 컨트롤러 권한을 빌려 남의 리소스를 바꿀 수 있게 된다.
var errTargetNotOwned = errors.New("target exists and is not controlled by this OctoVault")

// appliedOutput 대상에 적용한 결과. 상태에는 syncedStatus 가 한 번에 반영한다.
type appliedOutput struct {
	resolvedType string
	targetUID    types.UID
	rev          string
	extRefs      []octovaultv1alpha1.ExternalRefStatus

	// revLookupErr 커밋 조회가 실패해 rev 를 확정하지 못했다(revisionFor).
	revLookupErr error
}

// applyOutput values.yaml 의 값을 풀어 대상에 적용한다. 값을 풀지 못한 것(키 오류, 외부 소스 조회 실패)은
// poll 주기에 다시 본다. 백오프로 재시도하면 외부 서비스의 throttling 을 유발한다.
func (r *OctoVaultReconciler) applyOutput(ctx context.Context, ov *octovaultv1alpha1.OctoVault, doc valuesDoc,
	kind targetKind, gitRev gitRevision, targetNS string) (appliedOutput, error) {

	data := make(map[string][]byte, len(doc.Spec.Data))
	var extRefs []octovaultv1alpha1.ExternalRefStatus
	for _, it := range doc.Spec.Data {

		k := strings.TrimSpace(it.Key)

		// 외부 소스 조회 실패는 poll 주기로 물러난다.
		val, ref, f := r.resolveItem(ctx, k, it, kind.acceptsExternal())
		if f != nil {

			return appliedOutput{}, reconcile.TerminalError(f)
		}

		data[k] = val
		if ref != nil {

			extRefs = append(extRefs, *ref)
		}
	}

	targetUID, rev, err := r.applyTarget(ctx, ov, targetWrite{
		kind: kind, ns: targetNS, name: ov.Spec.TargetName,
		gitRev: gitRev, dataHash: sha256OfMap(data), data: data,
		userLabels: doc.Metadata.Labels, userAnnotations: doc.Metadata.Annotations,
	})
	if err != nil {

		return appliedOutput{}, r.applyError(ov, lowerName(kind), err)
	}

	return appliedOutput{resolvedType: kind.name(), targetUID: targetUID, rev: rev, extRefs: extRefs,
		revLookupErr: gitRev.lookupErr}, nil
}

// applyError 대상 적용 실패를 상태에 남길 실패로 바꾼다. 재시도해도 결과가 같은 실패는 poll 주기에 다시 보고,
// 일시적 실패는 rate limiter 간격으로 다시 시도한다.
func (r *OctoVaultReconciler) applyError(ov *octovaultv1alpha1.OctoVault, kind string, err error) error {
	// 소유하지 않은 리소스는 재시도해도 결과가 같다. 사용자가 이름을 바꾸거나
	// 기존 리소스를 정리할 때까지 poll 주기로 물러난다.
	//
	// 대상이 더는 이 OctoVault 의 것이 아니므로(예: 다른 OctoVault 가 adopt 로 가져감) status.targetUID 도
	// 비운다. 남겨 두면 나중에 owner-uid 가 지워졌을 때 그 대상을 다시 자기 것으로 볼 수 있다.
	if errors.Is(err, errTargetNotOwned) {

		ov.Status.TargetUID = ""
		return permanentFailure(octovaultv1alpha1.ReasonTargetNotOwned, err.Error())
	}

	cause := kubeCause(err)

	return r.targetWriteFailure(ov, octovaultv1alpha1.ReasonApplyFailed,
		fmt.Sprintf("failed to apply %s: %v", kind, cause), cause)
}

// targetWriteFailure 대상 쓰기의 실패를 분류한다. 대상 쓰기는 대상 적용(apply, 이관/정리 patch), 이전 종류의 대상
// 삭제(deleteStaleTarget), 이전 이름의 대상 놓아주기(releaseRenamedTargets)다. 셋 모두 소유를 판단할 때 읽은
// 대상의 resourceVersion 이나 UID 를 전제 조건으로 보내므로, conflict(409)의 뜻이 같다: 대상이 그사이 바뀌었다.
// 그래서 같은 규칙을 쓴다. 모든 원인이 conflict 이면 연속 maxSilentTargetConflicts 번까지는 상태를 바꾸지 않고
// 다시 시도하고(tolerateTargetConflict), 그 밖은 kubeFailure 로 분류한다. 연속 횟수는 Reconcile 이 초기화한다.
func (r *OctoVaultReconciler) targetWriteFailure(ov *octovaultv1alpha1.OctoVault, reason, msg string, err error) error {
	if onlyConflicts(err) && r.tolerateTargetConflict(ov) {

		return silentRetry{err: err}
	}

	return kubeFailure(reason, msg, err)
}

// maxSilentTargetConflicts 대상 쓰기 conflict 를 실패로 기록하지 않고 다시 시도하는 연속 횟수.
const maxSilentTargetConflicts = 3

// tolerateTargetConflict 대상 쓰기의 conflict 를 조용히 다시 시도해도 되면 true.
//
// 대상 쓰기(targetWriteFailure)는 소유를 판단한 객체의 resourceVersion 이나 UID 를 함께 보내므로, conflict 는
// 대상이 그사이 바뀌었다는 뜻이다. 대부분 곧 풀린다(캐시가 방금 쓴 내용을 아직 받지 못한 경우). 하지만 다른 주체가
// 같은 대상을 계속 고치면 영원히 이어지므로, 연속 maxSilentTargetConflicts 번을 넘으면 그 쓰기의 실패
// (ApplyFailed, StaleTargetCleanupFailed)로 드러낸다. conflict 가 아닌 결과(성공이나 다른 실패)가 나오면 초기화한다.
func (r *OctoVaultReconciler) tolerateTargetConflict(ov *octovaultv1alpha1.OctoVault) bool {

	n := 0
	r.state(ov, func(s *objectState) {

		s.targetConflicts++
		n = s.targetConflicts
	})

	return n <= maxSilentTargetConflicts
}

// targetWrite applyTarget 이 쓸 대상 하나.
type targetWrite struct {
	kind     targetKind
	ns, name string
	gitRev   gitRevision
	// dataHash data 의 해시. 대상의 AnnoDataHash 어노테이션에 쓰고, 커밋 조회가 실패했을 때 내용이 지난번과
	// 같은지 보는 데 쓴다(revisionFor).
	dataHash        string
	data            map[string][]byte
	userLabels      map[string]string
	userAnnotations map[string]string
}

// applyTarget 대상을 values.yaml 대로 만든다. 없으면 만들고, 있으면 이 OctoVault 가 관리해도 되는지
// 확인한 뒤(claimTarget) Server-Side Apply 로 쓰고, apply 로는 지울 수 없는 것을 정리한다(cleanupTarget).
// 쓴 대상의 UID 와 revision 라벨에 쓴 값을 돌려준다.
//
// 새 대상은 Create 로 만든다. 조회(NotFound)와 쓰기 사이에 다른 주체가 같은 이름으로 만들면, apply 는 그 객체를
// 소유 확인 없이 덮어쓴다. Create 는 그런 객체가 있으면 AlreadyExists 로 실패한다.
func (r *OctoVaultReconciler) applyTarget(ctx context.Context, ov *octovaultv1alpha1.OctoVault,
	w targetWrite) (types.UID, string, error) {

	// 이 종류로 쓰면, 나중에 다른 종류로 바뀌었을 때 이 대상이 남을 수 있다. 쓰기가 실패해도(Create 는 됐는데
	// 정리가 실패한 경우 등) 남았을 수 있으므로 쓰기 전에 확인 기록을 지운다(deleteStaleTarget).
	r.state(ov, func(s *objectState) { s.setStaleCleared(staleTarget{kind: w.kind.name(), name: w.name}, false) })

	existing := w.kind.newObject()
	err := r.Get(ctx, types.NamespacedName{Namespace: w.ns, Name: w.name}, existing)
	if apierrors.IsNotFound(err) {

		rev := r.revisionFor(ov, w.gitRev, nil, w.dataHash)
		obj := w.kind.build(metav1.ObjectMeta{Labels: w.labels(ov, rev), Annotations: w.annotations(ov), Name: w.name,
			Namespace: w.ns}, w.data)
		if err = r.Create(ctx, obj, client.FieldOwner(FieldOwner)); err == nil {

			r.ownWrites.record(obj)
		}

		return obj.GetUID(), rev, err
	} else if err != nil {

		return "", "", err
	}

	owned := ownedBy(existing, ov)
	if !owned {

		claimable, err := r.claimTarget(ctx, existing, ov)
		if err != nil {

			return "", "", fmt.Errorf("%s %s/%s: %w", lowerName(w.kind), w.ns, w.name, err)
		}

		if !claimable {

			return "", "", fmt.Errorf("%s %s/%s: %w", lowerName(w.kind), w.ns, w.name, errTargetNotOwned)
		}
	}

	// 이어받는 대상의 기록은 이 OctoVault 가 쓴 것이 아니므로 revision 판단에 쓰지 않는다.
	var previous metav1.Object
	if owned {

		previous = existing
	}

	rev := r.revisionFor(ov, w.gitRev, previous, w.dataHash)
	applied := w.kind.newObject()
	apply := w.kind.applyConfiguration(w.name, w.ns, w.labels(ov, rev), w.annotations(ov), w.data, existing)
	if err := r.serverSideApply(ctx, existing, apply, applied); err != nil {

		return "", "", err
	}

	return applied.GetUID(), rev, r.cleanupTarget(ctx, applied, ov, func() bool {

		return w.kind.dropUndeclared(applied, w.data)
	})
}

func (w targetWrite) labels(ov *octovaultv1alpha1.OctoVault, rev string) map[string]string {

	return mergeMetadata(buildSysLabels(ov, rev), w.userLabels)
}

func (w targetWrite) annotations(ov *octovaultv1alpha1.OctoVault) map[string]string {

	return mergeMetadata(buildSysAnnotations(ov, w.dataHash), w.userAnnotations)
}

// cleanupTarget apply 로는 지울 수 없는(다른 field manager 가 가진) 것 중 대상에 남으면 안 되는 것을 지운다.
//   - octovault.it/adopt, octovault.it/retained-from(-uid): 이어받은 뒤에도 남으면 adopt 가 한 번으로 끝나지 않아,
//     이 OctoVault 가 지워진 뒤 다른 OctoVault 가 동의 없이 가져갈 수 있다. retained-from-uid 가 남으면 이전에
//     놓아준 OctoVault 가 adopt 없이 다시 가져갈 수 있다(releasedBy).
//   - 이 OctoVault 를 가리키는 이전 버전의 ownerReference: 남으면 foreground 삭제에서 GC 가 대상을 지운다.
//   - dropExtra 가 지우는 것. data 는 values.yaml 과 정확히 같아야 하므로 선언하지 않은 키를 지운다.
//
// 지울 것이 없으면 쓰지 않는다. resourceVersion 을 함께 보내 그사이 바뀐 객체를 덮지 않는다.
func (r *OctoVaultReconciler) cleanupTarget(ctx context.Context, obj client.Object, ov *octovaultv1alpha1.OctoVault,
	dropExtra func() bool) error {

	return r.patchTarget(ctx, obj, ov, func(obj client.Object) bool {

		changed := dropLegacyOwnerRef(obj, ov.UID)
		changed = deleteKeys(obj.GetAnnotations(), AnnoOVAdopt, AnnoOVRetainedBy, AnnoOVRetainedFromUID) || changed

		return dropExtra() || changed
	})
}

// patchTarget mutate 가 obj 를 바꾸면 바뀐 것만 merge patch 로 쓴다. 대상 메타데이터를 고치는 쓰기(정리, 이관,
// 놓아주기)는 모두 이것을 거친다.
//
//   - Update 와 달리 객체 전체를 보내지 않는다. Secret 이면 고치지 않은 data 까지 요청과 감사 로그에 실린다.
//   - obj 의 resourceVersion 을 함께 보낸다(optimistic lock). 소유 판단에 쓴 객체가 그사이 바뀌었으면 conflict 로
//     실패해, 낡은 판단으로 남의 객체를 고치지 않는다.
//   - 바뀐 것이 없으면 쓰지 않는다.
//
// 쓴 뒤에도 ov 가 대상을 가지고 있으면(ownedBy) 그 쓰기를 컨트롤러 자신의 쓰기로 남긴다(ownWrites). 그 변경에 반응할
// OctoVault 는 ov 자신뿐이다. 놓아주는 쓰기(releaseTarget)는 남기지 않는다. 그 변경은 대상을 넘겨받으려고 기다리는
// 다른 OctoVault(octovault.it/adopt, mayClaim)를 깨워야 한다.
func (r *OctoVaultReconciler) patchTarget(ctx context.Context, obj client.Object, ov *octovaultv1alpha1.OctoVault,
	mutate func(client.Object) bool) error {

	before := obj.DeepCopyObject().(client.Object)
	if !mutate(obj) {

		return nil
	}

	if err := r.Patch(ctx, obj, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{}),
		client.FieldOwner(FieldOwner)); err != nil {

		return err
	}
	if ownedBy(obj, ov) {

		r.ownWrites.record(obj)
	}

	return nil
}

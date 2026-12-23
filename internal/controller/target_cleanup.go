package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	octovaultv1alpha1 "github.com/octovault/octovault/api/v1alpha1"
)

// deleteStaleTarget 이전 종류(kind)의 대상을 지운다. 이 OctoVault 가 소유한 것만 지운다.
//
// 평소에는 매 poll 마다 API 를 부르지 않도록 대상 메타데이터 캐시로 존재와 소유를 확인한다. 지우는 데에는 이름과
// UID 만 있으면 된다. 다만 이 캐시는 managed-by 라벨로 범위가 좁혀져 있어, 그 라벨이 지워지거나 바뀐 대상은
// 보이지 않는다. 캐시에 없다는 것만으로는 남은 대상이 없다고 할 수 없다.
//
// 그래서 이 프로세스가 API 서버에서 읽어 남은 것이 없음을 확인한 (종류, 이름)만 캐시로 본다(objectState.staleCleared).
// 확인은 정리가 성공했을 때(없거나, 남의 것이거나, 지웠을 때) 남기고, 정리가 실패하거나 이 OctoVault 가 그 종류로
// 쓰면(applyTarget) 지운다. 이 OctoVault 소유의 대상이 새로 생기는 것은 그 종류로 쓸 때이므로, 확인한 뒤의 캐시
// 조회는 놓치는 것이 없다. 기록은 메모리에만 두므로 프로세스가 새로 뜨면(재시작, 리더 교체) 한 번은 API 서버에서 읽는다.
// 컨트롤러가 캐시를 믿어도 되는 때를 메모리에 두는 것은 ReplicaSet 컨트롤러의 expectations 와 같은 방식이다.
//
// status 의 기록(Ready reason, ResolvedType)으로 판단하지 않는다. Ready reason 은 사이에 끼는 다른 실패(FetchFailed
// 등)에 덮어써져, 라벨이 바뀐 대상이 이 OctoVault 소유로 남은 채(다른 OctoVault 가 adopt 로도 가져갈 수 없다) 다시
// 찾지 못하게 된다.
func (r *OctoVaultReconciler) deleteStaleTarget(ctx context.Context, ov *octovaultv1alpha1.OctoVault,
	kind targetKind) error {

	key := types.NamespacedName{Namespace: ov.Namespace, Name: ov.Spec.TargetName}
	stale := staleTarget{kind: kind.name(), name: key.Name}

	cleared := false
	r.state(ov, func(s *objectState) { cleared = s.staleCleared[stale] })

	var reader client.Reader = r.Client
	found := kind.newObject()
	if metadata := r.targetMetadata(); metadata != nil && cleared {

		reader, found = metadata, newMetadata(kind)
	}

	err := r.deleteOwnedTarget(ctx, ov, kind, reader, key, found)
	r.state(ov, func(s *objectState) { s.setStaleCleared(stale, err == nil) })

	return err
}

// deleteOwnedTarget reader 로 key 의 kind 대상을 found 에 읽고, 이 OctoVault 소유면 지운다. 없거나 남의 것이면 nil.
func (r *OctoVaultReconciler) deleteOwnedTarget(ctx context.Context, ov *octovaultv1alpha1.OctoVault, kind targetKind,
	reader client.Reader, key types.NamespacedName, found client.Object) error {

	if err := reader.Get(ctx, key, found); err != nil {

		return client.IgnoreNotFound(err)
	}

	if !ownedBy(found, ov) {

		return nil
	}

	obj := kind.newObject()
	obj.SetName(key.Name)
	obj.SetNamespace(key.Namespace)

	return r.deleteWithUID(ctx, obj, found.GetUID())
}

// deleteWithUID 조회와 삭제 사이에 같은 이름으로 다시 만들어진 객체를 지우지 않도록 UID 를 고정해 지운다.
func (r *OctoVaultReconciler) deleteWithUID(ctx context.Context, obj client.Object, uid types.UID) error {

	err := r.Delete(ctx, obj, client.Preconditions{UID: &uid})

	return client.IgnoreNotFound(err)
}

// orphanTargets OctoVault 를 지울 때 대상을 지우지 않고 놓아준다(releaseTarget).
//
// 현재 spec.targetName 만 보면 안 된다. 놓아주기 전에 이름을 바꾼 대상(releaseRenamedTargets 가 실패했거나
// 아직 돌지 않은 경우)도 이 OctoVault 소유로 남아 있다. 그래서 owner 라벨로 두 종류를 모두 찾는다. 한 번뿐인
// 처리이므로 캐시에 기대지 않고 API 서버에서 찾는다(fromAPI). 라벨이 없는 오래된 대상을 위해 현재 이름도
// 직접 확인한다. releaseTarget 은 이 OctoVault 의 소유 표시만 지우므로 남의 리소스에는 영향이 없다.
//
// 대상은 언제나 OctoVault 와 같은 네임스페이스에 만든다(다른 네임스페이스는 InvalidTargetNamespace 로
// 거부한다). spec.targetNamespace 를 나중에 다른 값으로 바꿔도 실제 대상은 원래 네임스페이스에 있다.
func (r *OctoVaultReconciler) orphanTargets(ctx context.Context, ov *octovaultv1alpha1.OctoVault) error {

	release := func(obj client.Object) bool { return releaseTarget(obj, ov) }

	var labeled []string
	errs := []error{r.updateOwnedTargets(ctx, ov, fromAPI,
		func(kind targetKind, m metav1.Object) bool {
			if m.GetName() == ov.Spec.TargetName {

				labeled = append(labeled, kind.name())
			}

			return true
		}, release)}

	current := types.NamespacedName{Namespace: ov.Namespace, Name: ov.Spec.TargetName}
	for _, kind := range targetKinds {
		if slices.Contains(labeled, kind.name()) {

			continue
		}

		obj := kind.newObject()
		if err := r.apiReader().Get(ctx, current, obj); err != nil {
			if !apierrors.IsNotFound(err) {

				errs = append(errs, err)
			}

			continue
		}

		if err := r.patchTarget(ctx, obj, ov, release); err != nil && !apierrors.IsNotFound(err) {

			errs = append(errs, err)
		}
	}

	return errors.Join(errs...)
}

// migrateLegacyTargets 이전 버전이 남긴 모양의 대상을 owner 라벨로 한 번에 찾아 지금 모양으로 바꾼다. 두 종류 모두,
// 동기화가 실패하는 동안이나 targetName 을 바꾸기 전 이름으로 남은 대상도 빠지지 않는다.
//
//   - 이전 버전의 ownerReference 가 남은 대상: ownerReference 를 떼고 owner-uid 를 쓴다.
//   - 이 OctoVault 가 놓아준 뒤에도 어느 OctoVault 의 것인지 가리키는 표시가 남은 대상(releasedBy): 이전 빌드는
//     놓아줄 때 owner-uid 만 지웠다. 그 대상은 이 OctoVault 의 것이 아니므로 releaseRenamedTargets(ownedBy)가
//     고르지 않는다. 남은 표시만 지운다(releaseTarget). 지금 targetName 의 대상은 이번 동기화가 다시 가져가며
//     표시를 다시 쓰므로 건너뛴다.
//   - 같은 이름의, 지금은 없는 OctoVault 가 놓아준 뒤 표시가 남은 대상(leftByDeleted): 이전 빌드와 이전 릴리스는
//     OctoVault 를 지울 때도 이름 표시를 남겼다. 놓아준 OctoVault 가 없으니 그 표시를 지울 주체는 표시가 가리키는
//     이름의 OctoVault, 곧 같은 이름으로 다시 만든 이 OctoVault 뿐이다. 소유는 바꾸지 않고 표시만 지운다
//     (dropOwnerMarks). 놓아준 기록(retained-from, retained-from-uid)은 원래 OctoVault 의 것으로 남기고, 다시
//     관리하려면 adopt 가 필요하다. 지금 targetName 의 대상도 지운다. adopt 없이는 이번 동기화가 가져가지 않는다.
//
// 실패해도 동기화는 계속한다(다음 reconcile 에서 다시 시도한다). 한 번 모두 바꾸면 프로세스가 살아 있는 동안 다시
// 찾지 않는다. 새로 만드는 대상에는 ownerReference 가 붙지 않고, 새로 놓아주는 대상에서는 표시를 함께 지운다.
func (r *OctoVaultReconciler) migrateLegacyTargets(ctx context.Context, ov *octovaultv1alpha1.OctoVault) {
	done := false
	r.state(ov, func(s *objectState) { done = s.migrated })
	if done {

		return
	}

	var live octovaultv1alpha1.OctoVaultList
	if err := r.List(ctx, &live, client.InNamespace(ov.Namespace)); err != nil {

		logf.FromContext(ctx).Error(err,
			"failed to list OctoVaults to migrate targets left by an earlier version; retrying at the next reconcile")
		return
	}

	err := r.updateOwnedTargets(ctx, ov, fromCache,
		func(_ targetKind, m metav1.Object) bool {
			return hasOwnerRef(m, ov.UID) || (m.GetName() != ov.Spec.TargetName && releasedBy(m, ov)) ||
				leftByDeleted(m, live.Items)
		},
		func(obj client.Object) bool {
			if releasedBy(obj, ov) {

				return releaseTarget(obj, ov)
			}

			if leftByDeleted(obj, live.Items) {

				return dropOwnerMarks(obj)
			}

			if !dropLegacyOwnerRef(obj, ov.UID) {

				return false
			}

			setAnnotations(obj, map[string]string{AnnoOVOwnerUID: string(ov.UID)})

			return true
		})
	if err != nil {

		logf.FromContext(ctx).Error(err,
			"failed to migrate targets left by an earlier version; retrying at the next reconcile")
		return
	}

	r.state(ov, func(s *objectState) { s.migrated = true })
}

// releaseRenamedTargets spec.targetName 을 바꾸기 전 이름으로 남은, 이 OctoVault 의 대상을 놓아준다(두 종류 모두).
// 대상은 지우지 않고 소유 표시만 지운다(releaseTarget). OctoVault 를 지울 때와 같다.
//
// 놓아주지 않으면 이전 대상은 계속 이 OctoVault 소유로 남아, 다른 OctoVault 가 adopt 로도 가져갈 수 없고
// (claimTarget 은 살아 있는 소유자의 대상을 가져오지 않는다) 이 OctoVault 를 지울 때까지 잠긴다.
//
// 남은 대상을 status 에 따로 기록하지 않고 owner 라벨로 매번 찾는다(Flux 의 inventory 와 같은 방식). 기록은
// 사이에 끼는 다른 실패에 덮어써질 수 있다. 찾기는 캐시에서 하므로 남은 대상이 없으면 API 호출이 없다.
// 이미 놓아준 대상은 owner 라벨이 지워져(releaseTarget) 목록에 잡히지 않는다. 이전 빌드가 표시를 남긴 채 놓아준
// 대상은 migrateLegacyTargets 가 한 번 정리한다.
// status.targetUID 로 소유를 판단하는 경우가 있으므로, 상태를 이번 동기화 결과로 바꾸기 전에 부른다.
func (r *OctoVaultReconciler) releaseRenamedTargets(ctx context.Context, ov *octovaultv1alpha1.OctoVault) error {

	return r.updateOwnedTargets(ctx, ov, fromCache,
		func(_ targetKind, m metav1.Object) bool {
			return m.GetName() != ov.Spec.TargetName && ownedBy(m, ov)
		},
		func(obj client.Object) bool { return releaseTarget(obj, ov) })
}

// targetSource ownedTargets 가 대상을 어디서 찾는지.
type targetSource bool

const (
	// fromCache 대상 메타데이터 캐시가 있으면 그 캐시에서 찾는다. 매 reconcile 마다 불러도 된다.
	fromCache targetSource = false
	// fromAPI 캐시를 거치지 않고 API 서버에서 찾는다(apiReader). 메타데이터 캐시는 managed-by 라벨로 범위가
	// 좁혀져 있어 그 라벨이 지워진 대상이 보이지 않고, 방금 만든 대상을 아직 받지 못했을 수 있다. 한 번뿐인 삭제 처리처럼 빠짐없이 찾아야 할 때 쓴다.
	fromAPI targetSource = true
)

// updateOwnedTargets owner 라벨이 이 OctoVault 를 가리키는 대상(두 종류 모두) 가운데 want 가 고른 것을 전체 객체로
// 읽어 mutate 하고, 바뀌었으면 쓴다(patchTarget). 쓰기는 읽은 resourceVersion 을 함께 보내므로 그사이 바뀐 대상은
// conflict 로 실패한다. 이미 지워진 대상은 실패로 보지 않는다. 하나가 실패해도 나머지는 계속하고, 실패를 모두 모아 돌려준다.
func (r *OctoVaultReconciler) updateOwnedTargets(ctx context.Context, ov *octovaultv1alpha1.OctoVault, src targetSource,
	want func(targetKind, metav1.Object) bool, mutate func(client.Object) bool) error {

	owned := client.MatchingLabels{LabelOVOwnerNS: ov.Namespace, LabelOVOwnerName: labelSafe(ov.Name)}

	var errs []error
	for _, kind := range targetKinds {

		candidates, full, err := r.ownedTargets(ctx, kind, ov.Namespace, owned, src)
		if err != nil {

			errs = append(errs, fmt.Errorf("list %s targets: %w", lowerName(kind), err))
			continue
		}

		for _, m := range candidates {
			if !want(kind, m) {

				continue
			}

			// 메타데이터만 읽었으면 쓰기 전에 전체 객체를 읽는다. 목록이 이미 전체 객체면 그대로 쓴다.
			obj := m
			if !full {

				obj = kind.newObject()
				if err := r.Get(ctx, types.NamespacedName{Namespace: ov.Namespace, Name: m.GetName()}, obj); err != nil {
					if !apierrors.IsNotFound(err) {

						errs = append(errs, fmt.Errorf("%s %s: %w", lowerName(kind), m.GetName(), err))
					}

					continue
				}
			}

			if err := r.patchTarget(ctx, obj, ov, mutate); err != nil && !apierrors.IsNotFound(err) {

				errs = append(errs, fmt.Errorf("%s %s: %w", lowerName(kind), obj.GetName(), err))
			}
		}
	}

	return errors.Join(errs...)
}

// ownedTargets ns 에서 owned 라벨이 붙은 kind 대상들. src 가 fromCache 이고 대상 메타데이터 캐시가 있으면 그
// 캐시에서 메타데이터만 읽고(full 은 false), 아니면 전체 객체를 API 서버에서 읽는다(full 은 true; r.Client 도 Secret 과
// ConfigMap 은 캐시를 거치지 않는다). 전체 객체는 이미 복사본이므로 호출자가 다시 읽지 않고 쓴다.
func (r *OctoVaultReconciler) ownedTargets(ctx context.Context, kind targetKind, ns string, owned client.MatchingLabels,
	src targetSource) ([]client.Object, bool, error) {

	if metadata := r.targetMetadata(); metadata != nil && src == fromCache {

		list := &metav1.PartialObjectMetadataList{}
		list.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind(kind.name() + "List"))
		if err := metadata.List(ctx, list, client.InNamespace(ns), owned); err != nil {

			return nil, false, err
		}

		objs := make([]client.Object, 0, len(list.Items))
		for i := range list.Items {
			objs = append(objs, &list.Items[i])
		}

		return objs, false, nil
	}

	var reader client.Reader = r.Client
	if src == fromAPI {

		reader = r.apiReader()
	}

	list := kind.newList()
	if err := reader.List(ctx, list, client.InNamespace(ns), owned); err != nil {

		return nil, false, err
	}

	items, err := meta.ExtractList(list)
	if err != nil {

		return nil, false, err
	}

	objs := make([]client.Object, 0, len(items))
	for _, item := range items {
		objs = append(objs, item.(client.Object))
	}

	return objs, true, nil
}

func hasOwnerRef(obj metav1.Object, uid types.UID) bool {
	for _, o := range obj.GetOwnerReferences() {
		if o.UID == uid {

			return true
		}
	}

	return false
}

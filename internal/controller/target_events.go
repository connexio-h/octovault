package controller

import (
	"context"
	"encoding/json"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/structured-merge-diff/v4/fieldpath"

	octovaultv1alpha1 "github.com/octovault/octovault/api/v1alpha1"
)

// 대상 리소스 watch 가 반응할 변경만 고른다.
//
// reconcile 은 values.yaml 을 GitHub 에서 다시 받고 외부 소스를 조회하므로, 대상의 아무 변경에나 반응하면
// 다른 주체(mutating webhook, Kyverno, Argo CD 추적 어노테이션 등)가 메타데이터를 고칠 때마다 그 비용이 든다.
// 그래서 컨트롤러가 책임지는 부분이 바뀐 경우에만 reconcile 한다. 그 밖의 메타데이터 변경은 poll 주기에
// 맞춘다. 삭제와 생성은 항상 반응한다.
//
// 대상을 Update 로 통째로 다시 쓰던 때는 이 필터가 "컨트롤러가 지움 → 상대가 다시 붙임" 루프도 막았다.
// Server-Side Apply 로는 다른 주체의 라벨/어노테이션을 지우지 않으므로 그 루프는 생기지 않는다.
//
// 컨트롤러가 관리하는 키는 systemLabelKeys / systemAnnotationKeys(labels.go)다. 컨트롤러가 읽어 소유를 판단하는
// 입력 가운데 사용자가 붙이는 adopt(adoptRequested, target_ownership.go)도 본다.
//
// own 이 있으면 컨트롤러 자신의 쓰기로 생긴 변경은 무시한다(ownWrites).
func targetEventFilter[T client.Object](own *ownWrites) predicate.TypedFuncs[T] {
	return predicate.TypedFuncs[T]{
		UpdateFunc: func(e event.TypedUpdateEvent[T]) bool {
			if own != nil && own.ours(e.ObjectNew) {

				return false
			}

			return targetChanged(e.ObjectOld, e.ObjectNew)
		},
		// 컨트롤러가 만든 대상의 Create 이벤트도 같은 쓰기다. 컨트롤러가 다시 시작하면 informer 가 모든 대상을 Create 로
		// 다시 알리는데, 그때는 기록이 비어 있어 평소대로 reconcile 한다.
		CreateFunc: func(e event.TypedCreateEvent[T]) bool {

			return own == nil || !own.ours(e.Object)
		},
		DeleteFunc: func(e event.TypedDeleteEvent[T]) bool {
			if own != nil {

				own.forget(e.Object)
			}

			return true
		},
	}
}

// targetChanged 컨트롤러가 되돌려야 하는 변경인지 본다.
func targetChanged(oldObj, newObj client.Object) bool {
	// owner-uid 는 systemAnnotationKeys 로 비교한다. 이전 버전이 붙인 ownerReference 변화도 본다.
	if controllerUID(oldObj) != controllerUID(newObj) {

		return true
	}

	if !sameKeys(oldObj.GetLabels(), newObj.GetLabels(), systemLabelKeys) ||
		!sameKeys(oldObj.GetAnnotations(), newObj.GetAnnotations(), systemAnnotationKeys) {

		return true
	}

	// adopt 는 요청하게 되는 변경에만 반응한다. 이어받은 뒤 cleanupTarget 이 지우는 것에는 반응할 필요가 없다.
	if adoptRequested(newObj) && !adoptRequested(oldObj) {

		return true
	}

	// watch 는 메타데이터만 받으므로 값(data, binaryData)은 보이지 않는다. 값을 바꾼 쓰기는 managedFields 에 쓴 주체의
	// 항목으로 남으므로, 컨트롤러가 아닌 주체가 값 필드에 쓴 기록이 바뀌었는지로 손으로 고친 값을 알아챈다. 다른 주체가
	// 메타데이터만 고친 쓰기는 값 필드를 갖지 않아 여기에 걸리지 않는다.
	if !equality.Semantic.DeepEqual(foreignValueWrites(oldObj), foreignValueWrites(newObj)) {

		return true
	}

	// 키를 지우기만 한 쓰기는 쓴 주체의 항목에 남지 않는다. API 서버는 지워진 필드를 모든 주체의 소유에서 빼고, 쓴 주체는
	// 얻은 필드가 없어 항목이 생기지도, 시각이 바뀌지도 않는다. 그래서 컨트롤러가 소유한 값 필드가 줄었는지로 본다.
	// 컨트롤러 자신이 키를 빼고 쓴 것(values.yaml 에서 키를 지움)도 줄지만, 그 쓰기는 ownWrites 가 먼저 거른다.
	return ownValueFieldsShrank(oldObj, newObj)
}

// valueFields 대상의 값이 담기는 최상위 필드. Secret 의 stringData 는 저장되지 않고 data 로 남는다.
var valueFields = []string{"data", "binaryData"}

// ownValueFieldsShrank 컨트롤러(FieldOwner)가 소유한 값 필드 가운데 oldObj 에 있고 newObj 에 없는 것이 있는지.
//
// Create 가 남긴 Update 항목과 Apply 항목을 합쳐 본다. upgradeManagedFields 가 Update 항목을 Apply 항목으로 옮겨도
// 합은 줄지 않는다. 읽을 수 없는 항목이 있으면 줄었을 수 있는 것으로 본다(놓치는 것보다 한 번 더 reconcile 하는 편이 낫다).
func ownValueFieldsShrank(oldObj, newObj client.Object) bool {

	before, err := ownValueFields(oldObj)
	if err != nil {

		return true
	}

	after, err := ownValueFields(newObj)
	if err != nil {

		return true
	}

	return !before.Difference(after).Empty()
}

// ownValueFields 컨트롤러가 소유한 값 필드(data, binaryData 의 키).
func ownValueFields(obj client.Object) (*fieldpath.Set, error) {

	owned := fieldpath.NewSet()
	for _, e := range obj.GetManagedFields() {
		if e.Manager != FieldOwner || e.FieldsV1 == nil {

			continue
		}

		s, err := fieldsOf(e)
		if err != nil {

			return nil, err
		}

		// 맵 자체(data)는 빼고 그 아래 키만 본다. 키를 모두 지워도 줄어든 키로 드러난다.
		s.Iterate(func(p fieldpath.Path) {
			if len(p) > 1 && p[0].FieldName != nil && slices.Contains(valueFields, *p[0].FieldName) {

				owned.Insert(p)
			}
		})
	}

	return owned, nil
}

// foreignValueWrites 컨트롤러가 아닌 field manager 가 값 필드에 쓴 managedFields 항목.
//
// 컨트롤러는 FieldOwner 로만 쓴다. 이전 버전의 field manager(legacyFieldManager)는 빼지 않는다. 그 이름은 kubebuilder
// 로 만든 다른 컨트롤러도 쓰므로, 빼면 그 컨트롤러가 값을 고친 것을 poll 주기까지 모른다. 그 대가로 이전 버전이 쓴
// 대상은 이관할 때(upgradeManagedFields 가 그 항목을 Apply 항목으로 옮겨 비운다) 대상마다 한 번 더 reconcile 한다.
// 그 뒤로 이전 버전의 항목은 다시 생기지 않는다.
func foreignValueWrites(obj client.Object) []metav1.ManagedFieldsEntry {

	var out []metav1.ManagedFieldsEntry
	for _, e := range obj.GetManagedFields() {
		if e.Manager == FieldOwner || e.FieldsV1 == nil {

			continue
		}

		var top map[string]json.RawMessage
		if err := json.Unmarshal(e.FieldsV1.GetRawBytes(), &top); err != nil {

			// 읽을 수 없는 항목은 값을 바꿨을 수 있는 것으로 본다(놓치는 것보다 한 번 더 reconcile 하는 편이 낫다).
			out = append(out, e)

			continue
		}

		for _, f := range valueFields {
			if _, ok := top["f:"+f]; ok {

				out = append(out, e)

				break
			}
		}
	}

	return out
}

func controllerUID(obj client.Object) string {
	if ref := metav1.GetControllerOf(obj); ref != nil {

		return string(ref.UID)
	}

	return ""
}

func sameKeys(a, b map[string]string, keys []string) bool {
	for _, k := range keys {
		if a[k] != b[k] {

			return false
		}
	}

	return true
}

// mapTargetToOctoVault 대상의 변경을 그것을 관리하는 OctoVault 와, 이어받기를 기다리는 OctoVault(mayClaim)의
// reconcile 요청으로 바꾼다.
//
// owner-name 라벨은 63자를 넘는 이름을 해시로 줄여 담으므로 이름을 그대로 되돌릴 수 없다.
// 같은 네임스페이스의 OctoVault 를 캐시에서 찾아 labelSafe(name) 으로 맞춘다. 라벨이 사라진 경우를
// 위해 owner 어노테이션("<ns>/<labelSafe(name)>")도 본다.
//
// 이름이 맞아도 그 OctoVault 의 대상(ownedBy)일 때만 깨운다. 이름 표시는 소유가 아니다. 이전 빌드가 놓아준 대상은
// owner-uid 없이 이름 표시만 남았으므로, 이름만 보면 같은 이름으로 다시 만든 OctoVault(Helm/Argo 재설치)가 그 대상의
// 모든 변경에 깨어나 GitHub 요청을 쓰지만, reconcile 은 그 대상을 가져가지 않는다(claimTarget). ownedBy 는 owner-uid 가
// 지워진 자기 대상(status.targetUID)과 이전 버전의 ownerReference 도 소유로 보므로, 그 대상의 변경은 계속 전한다.
func (r *OctoVaultReconciler) mapTargetToOctoVault(ctx context.Context, obj client.Object) []reconcile.Request {
	if !adoptRequested(obj) {

		return r.octoVaultsForTarget(ctx, obj, nil)
	}

	return r.octoVaultsForTarget(ctx, obj, mayClaim)
}

// mapDeletedTargetToOctoVault 지워진 대상을 그것을 관리하던 OctoVault 와, 같은 이름을 대상으로 삼는(targetsName) 모든
// OctoVault 의 reconcile 요청으로 바꾼다.
//
// 이름이 비었으므로 그 이름을 기다리던 OctoVault(TargetNotOwned)가 이제 대상을 만들 수 있다. 지워진 대상을 다른
// OctoVault 가 가졌거나 아무도 갖지 않았어도(놓아준 대상) 마찬가지다. 살아 있는 대상의 변경은 이렇게 넓게 전하지
// 않는다(mapTargetToOctoVault). 삭제는 객체마다 한 번뿐이라 되풀이해 깨우지 않는다.
func (r *OctoVaultReconciler) mapDeletedTargetToOctoVault(ctx context.Context, obj client.Object) []reconcile.Request {

	return r.octoVaultsForTarget(ctx, obj, targetsName)
}

// octoVaultsForTarget obj 를 관리하는 OctoVault 와, waiting 이 고른 OctoVault 의 reconcile 요청. waiting 이 nil 이면
// 관리하는 OctoVault 만 찾는다.
func (r *OctoVaultReconciler) octoVaultsForTarget(ctx context.Context, obj client.Object,
	waiting func(metav1.Object, *octovaultv1alpha1.OctoVault) bool) []reconcile.Request {

	ns, nameKey := obj.GetLabels()[LabelOVOwnerNS], obj.GetLabels()[LabelOVOwnerName]
	if ns == "" || nameKey == "" {

		ns, nameKey = splitOwner(obj.GetAnnotations()[AnnoOVOwnerFull])
	}

	// 대상은 언제나 OctoVault 와 같은 네임스페이스에 있다. 라벨/어노테이션은 그 객체를 수정할 수 있는
	// 누구나 붙일 수 있으므로, 다른 네임스페이스를 가리키면 따르지 않는다. 따르면 다른 네임스페이스의
	// 사용자가 남의 OctoVault reconcile 을 계속 일으켜 그 PAT 의 GitHub 한도를 소모시킬 수 있다.
	if ns != obj.GetNamespace() {

		nameKey = ""
	}

	if nameKey == "" && waiting == nil {

		return nil
	}

	var list octovaultv1alpha1.OctoVaultList
	if err := r.List(ctx, &list, client.InNamespace(obj.GetNamespace())); err != nil {

		logf.FromContext(ctx).Error(err,
			"failed to list OctoVaults for a target event; the target will be checked at the next poll",
			"namespace", obj.GetNamespace(), "target", obj.GetName())
		return nil
	}

	reqs := make([]reconcile.Request, 0, 1)
	for i := range list.Items {

		ov := &list.Items[i]
		owner := nameKey != "" && labelSafe(ov.Name) == nameKey && ownedBy(obj, ov)
		if !owner && (waiting == nil || !waiting(obj, ov)) {

			continue
		}

		reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ov.Namespace, Name: ov.Name}})
	}

	return reqs
}

// mayClaim ov 가 obj 를 대상으로 삼고(spec.targetName) obj 에 이어받기가 요청되었는지(adoptRequested). 이벤트를
// 전할 곳을 고르는 데만 쓴다. 가져가도 되는지는 reconcile 에서 claimTarget 이 판단한다.
func mayClaim(obj metav1.Object, ov *octovaultv1alpha1.OctoVault) bool {

	return targetsName(obj, ov) && adoptRequested(obj)
}

// targetsName ov 의 대상(spec.targetName)이 obj 와 같은 이름인지. 대상은 언제나 OctoVault 와 같은 네임스페이스에 있다.
func targetsName(obj metav1.Object, ov *octovaultv1alpha1.OctoVault) bool {

	return ov.Namespace == obj.GetNamespace() && ov.Spec.TargetName == obj.GetName()
}

// splitOwner "<ns>/<name>" 을 나눈다. 형식이 맞지 않으면 빈 문자열.
func splitOwner(v string) (string, string) {

	ns, name, found := strings.Cut(v, "/")
	if !found {

		return "", ""
	}

	return ns, name
}

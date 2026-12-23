package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/structured-merge-diff/v4/fieldpath"
	"sigs.k8s.io/structured-merge-diff/v4/value"
)

// FieldOwner 대상(ConfigMap/Secret)을 쓰는 field manager.
//
// 대상은 Server-Side Apply 로 쓴다. 이 field manager 는 OctoVault 가 선언한 라벨/어노테이션/data 키를
// 소유하고, 선언하지 않게 된 키(values.yaml 에서 지운 라벨 등)는 API 서버가 지운다. 다만 다른 field manager 도
// 같은 키를 같은 값으로 소유하면(예: Argo CD/Helm 이 같은 공통 라벨을 apply) 소유가 공유되어, OctoVault 가
// 선언을 그만둬도 그 키는 남는다. 다른 주체(mutating webhook, kubectl label 등)가 붙인 라벨/어노테이션은
// 건드리지 않는다.
const FieldOwner = "octovault"

// dataHashField 이전 버전의 field manager 를 찾는 표식. data-hash 어노테이션은 OctoVault 만 쓴다.
var dataHashField = fieldpath.MakePathOrDie("metadata", "annotations", AnnoDataHash)

// legacyFieldManager 대상을 Update 로 쓰던 이전 버전의 field manager. field manager 를 주지 않아 API 서버가
// User-Agent 의 바이너리 이름(이미지의 /manager)으로 정했다. kubebuilder 로 만든 다른 컨트롤러도 같은 이름을 쓰므로
// 이름만으로는 OctoVault 의 것인지 알 수 없다(ownUpdateEntry).
const legacyFieldManager = "manager"

// isOwnApplyEntry e 가 이 field manager 가 대상 본체(하위 리소스가 아닌)에 Apply 로 쓴 항목인지.
func isOwnApplyEntry(e metav1.ManagedFieldsEntry) bool {

	return e.Manager == FieldOwner && e.Operation == metav1.ManagedFieldsOperationApply && e.Subresource == ""
}

// ownUpdateEntry 대상에 data-hash 와 함께 Update 소유로 남은 항목 e 가 OctoVault 자신의 것인지. applied 는 대상에
// 이 field manager 의 Apply 항목(isOwnApplyEntry)이 있는지다. 자신의 항목이 가진 필드는 모두 OctoVault 가 쓴 것이다
// (이전 버전은 선언하지 않은 라벨/어노테이션을 매번 지웠다).
//
//   - FieldOwner: Create 가 남긴다.
//   - legacyFieldManager: Apply 항목이 아직 없을 때만이다. 이전 버전은 Server-Side Apply 를 쓰지 않았고, 이관
//     (upgradeManagedFields)은 Apply 항목을 만들면서 그 항목을 비운다. 그 뒤의 manager 항목은 같은 이름을 쓰는 다른
//     주체(kubebuilder 로 만든 컨트롤러 등)의 것이다.
func ownUpdateEntry(e metav1.ManagedFieldsEntry, applied bool) bool {

	return e.Manager == FieldOwner || (e.Manager == legacyFieldManager && !applied)
}

// serverSideApply desired(apply configuration)를 Server-Side Apply 로 쓰고, 결과를 out 에 담는다. existing 은 방금
// 읽은 대상이고, 호출자가 그 객체로 소유를 판단했다(claimTarget).
//
//   - 쓸 것이 없으면(targetUpToDate) 쓰지 않는다. 바뀌지 않은 apply 도 API 서버가 no-op 으로 처리하지만, 요청마다
//     admission webhook 과 감사 로그(Secret 은 write 감사 이벤트)를 거친다.
//   - existing 의 resourceVersion 을 함께 보낸다(optimistic lock). 그사이 대상이 바뀌었으면(다른 주체가 지우고
//     다시 만들었거나 다른 OctoVault 가 adopt 로 가져감) conflict 로 실패해, 낡은 소유 판단으로 남의 대상을
//     덮지 않는다. conflict 는 applyError 가 다시 시도한다.
//   - 다른 field manager 와 겹치는 필드는 강제로 가져온다(ForceOwnership).
func (r *OctoVaultReconciler) serverSideApply(ctx context.Context, existing client.Object, desired any,
	out client.Object) error {

	u, err := runtime.DefaultUnstructuredConverter.ToUnstructured(desired)
	if err != nil {

		return err
	}

	obj := &unstructured.Unstructured{Object: u}
	declared := fieldpath.SetFromValue(value.NewValueInterface(obj.Object))

	upToDate, err := targetUpToDate(existing, obj.Object, declared)
	if err != nil {

		return err
	}

	if upToDate {

		live, err := runtime.DefaultUnstructuredConverter.ToUnstructured(existing)
		if err != nil {

			return err
		}

		return runtime.DefaultUnstructuredConverter.FromUnstructured(live, out)
	}

	if err := r.upgradeManagedFields(ctx, existing, declared); err != nil {

		return err
	}

	// upgradeManagedFields 가 썼으면 existing 의 resourceVersion 도 그 결과로 바뀌어 있다.
	obj.SetResourceVersion(existing.GetResourceVersion())
	if err := r.Apply(ctx, client.ApplyConfigurationFromUnstructured(obj), client.FieldOwner(FieldOwner),
		client.ForceOwnership); err != nil {

		return err
	}
	r.ownWrites.record(obj)

	return runtime.DefaultUnstructuredConverter.FromUnstructured(obj.Object, out)
}

// targetUpToDate apply 해도 대상이 바뀌지 않는지 본다. 다음을 모두 만족해야 한다.
//   - 선언한 필드(declared)가 모두 같은 값으로 대상에 있다.
//   - OctoVault 의 소유(이 field manager 의 Apply 소유와, upgradeManagedFields 가 통째로 옮길 OctoVault 자신의
//     Update 소유)가 있고, 선언한 필드 밖의 것을 소유하지 않는다(apply 가 지울 것이 없다).
//   - 다른 주체의 Update 항목이 선언한 필드를 갖고 있지 않다. 그 필드는 선언하고 있는 지금 옮겨야 한다
//     (upgradeManagedFields 는 선언한 필드만 옮기므로, 선언을 그만둔 뒤에는 apply 가 지우지 못한다).
//
// OctoVault 자신의 Update 소유는 지금 옮기지 않는다. Create 로 만든 대상이 그렇다. 옮기는 것은 apply 가 지울
// 것이 생겼을 때(선언이 바뀌었을 때)만 필요하고, 그때 upgradeManagedFields 가 모두 옮긴다. 지금 옮기면 대상을
// 만든 바로 다음 reconcile 이 바뀐 것 없이 patch 와 apply 를 보낸다.
func targetUpToDate(existing client.Object, desired map[string]any, declared *fieldpath.Set) (bool, error) {

	owned := fieldpath.NewSet()
	ours := false
	applied := slices.ContainsFunc(existing.GetManagedFields(), isOwnApplyEntry)
	for _, e := range existing.GetManagedFields() {

		apply := isOwnApplyEntry(e)
		if !apply && e.Operation != metav1.ManagedFieldsOperationUpdate {

			continue
		}

		s, err := fieldsOf(e)
		if err != nil {

			return false, err
		}

		switch {
		case apply, s.Has(dataHashField) && ownUpdateEntry(e, applied):
			owned = owned.Union(s)
			ours = true
		case s.Has(dataHashField) && !s.Intersection(declared).Empty():
			return false, nil
		}
	}

	// Update 항목은 만든 map 자체(".")도 소유로 남긴다. 값이 있는 필드(leaf)만 견준다.
	if !ours || !owned.Leaves().Difference(declared).Empty() {

		return false, nil
	}

	live, err := runtime.DefaultUnstructuredConverter.ToUnstructured(existing)
	if err != nil {

		return false, err
	}

	same := true
	declared.Leaves().Iterate(func(p fieldpath.Path) {

		// 타입 정보(apiVersion, kind)는 캐시에서 읽은 객체에 비어 있을 수 있고 쓰는 값도 아니다.
		if len(p) == 1 && p[0].FieldName != nil && (*p[0].FieldName == "apiVersion" || *p[0].FieldName == "kind") {

			return
		}

		want, _ := lookupPath(desired, p)
		have, found := lookupPath(live, p)
		if !found || !reflect.DeepEqual(want, have) {

			same = false
		}
	})

	return same, nil
}

// lookupPath 필드 이름으로만 이루어진 경로의 값. 다른 경로 요소(리스트 등)는 찾지 못한 것으로 본다.
func lookupPath(obj map[string]any, p fieldpath.Path) (any, bool) {

	var cur any = obj
	for _, pe := range p {

		m, ok := cur.(map[string]any)
		if !ok || pe.FieldName == nil {

			return nil, false
		}

		if cur, ok = m[*pe.FieldName]; !ok {

			return nil, false
		}
	}

	return cur, true
}

func fieldsOf(e metav1.ManagedFieldsEntry) (*fieldpath.Set, error) {

	s := fieldpath.NewSet()
	if e.FieldsV1 == nil {

		return s, nil
	}

	if err := s.FromJSON(e.FieldsV1.GetRawReader()); err != nil {

		return nil, fmt.Errorf("managedFields of %s/%s: %w", e.Manager, e.Operation, err)
	}

	return s, nil
}

func fieldsV1Of(s *fieldpath.Set) (*metav1.FieldsV1, error) {

	raw, err := s.ToJSON()
	if err != nil {

		return nil, err
	}

	return metav1.NewFieldsV1(string(raw)), nil
}

// upgradeManagedFields Update 로 대상을 쓴 field manager 의 소유를 이 field manager 의 Apply 소유로 옮긴다
// (client-side apply 에서 Server-Side Apply 로 옮길 때의 방법).
//
// 이전 버전은 대상을 Get 한 뒤 통째로 Update 했다(legacyFieldManager). 새 대상을 Create 할 때도 Update 소유가
// 생긴다. 그대로 두면 values.yaml 에서 지운 키를 Update 쪽이 계속 소유해 apply 가 지우지 못한다. 대상을
// Update 로 쓴 OctoVault 는 언제나 data-hash 어노테이션을 썼으므로, 그 어노테이션을 소유한 Update 항목에서 옮긴다.
//
//   - OctoVault 자신의 항목(ownUpdateEntry): 모두 옮긴다.
//   - 그 밖의 항목: OctoVault 가 지금 선언한 필드(declared)만 옮긴다. 대상을 통째로 다시 쓴 다른 주체(Velero
//     복원, 덤프한 대상의 kubectl replace)도 data-hash 를 가진다. 그 항목의 라벨/어노테이션까지 옮기면
//     values.yaml 이 선언하지 않았다는 이유로 apply 가 지운다.
//
// 옮길 것이 없으면 아무것도 쓰지 않는다.
func (r *OctoVaultReconciler) upgradeManagedFields(ctx context.Context, obj client.Object,
	declared *fieldpath.Set) error {

	entries := obj.GetManagedFields()
	applied := slices.ContainsFunc(entries, isOwnApplyEntry)
	next := make([]metav1.ManagedFieldsEntry, 0, len(entries)+1)
	moved := fieldpath.NewSet()
	for _, e := range entries {
		if e.Operation == metav1.ManagedFieldsOperationUpdate {

			s, err := fieldsOf(e)
			if err != nil {

				return err
			}

			take := s.Intersection(declared)
			if ownUpdateEntry(e, applied) {

				take = s
			}

			if s.Has(dataHashField) && !take.Empty() {

				moved = moved.Union(take)
				rest := s.Difference(take)
				if rest.Empty() {

					continue
				}

				if e.FieldsV1, err = fieldsV1Of(rest); err != nil {

					return err
				}
			}
		}

		next = append(next, e)
	}

	if moved.Empty() {

		return nil
	}

	applyIdx := slices.IndexFunc(next, isOwnApplyEntry)
	if applyIdx < 0 {

		now := metav1.Now()
		next = append(next, metav1.ManagedFieldsEntry{
			Manager:    FieldOwner,
			Operation:  metav1.ManagedFieldsOperationApply,
			APIVersion: "v1",
			Time:       &now,
			FieldsType: "FieldsV1",
		})
		applyIdx = len(next) - 1
	}

	owned, err := fieldsOf(next[applyIdx])
	if err != nil {

		return err
	}

	if next[applyIdx].FieldsV1, err = fieldsV1Of(owned.Union(moved)); err != nil {

		return err
	}

	// resourceVersion 을 함께 보내 그사이 객체가 바뀌었으면 conflict 로 실패한다(csaupgrade 와 같은 방법).
	// "test" 연산은 실패하면 conflict 가 아니라 잘못된 요청(400)으로 돌아와 영구 실패로 분류된다.
	patch, err := json.Marshal([]map[string]any{
		{"op": "replace", "path": "/metadata/resourceVersion", "value": obj.GetResourceVersion()},
		{"op": "replace", "path": "/metadata/managedFields", "value": next},
	})
	if err != nil {

		return err
	}

	if err := r.Patch(ctx, obj, client.RawPatch(types.JSONPatchType, patch)); err != nil {

		return err
	}
	r.ownWrites.record(obj)

	return nil
}

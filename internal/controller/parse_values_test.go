package controller

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseValues_RejectsUnknownAndDuplicateKeys(t *testing.T) {

	cases := []struct {
		name    string
		yaml    string
		wantErr string
	}{
		{name: "unknown item key (typo)", yaml: `
metadata: {type: Secret}
spec:
  data:
    - {key: A, type: AwsSecretManager, name: n, jsonKye: k}
`, wantErr: "field jsonKye not found"},
		{name: "removed field", yaml: `
metadata: {type: Secret}
spec:
  data:
    - {key: A, type: NcpSecretManager, name: db-pass, ncpEndpoint: kr-global}
`, wantErr: "field ncpEndpoint not found"},
		{name: "unknown metadata key", yaml: `
metadata: {type: Secret, label: {a: b}}
spec: {data: []}
`, wantErr: "field label not found"},
		{name: "unknown top-level key", yaml: `
metadata: {type: ConfigMap}
spec: {data: []}
extra: 1
`, wantErr: "field extra not found"},
		{name: "duplicate key", yaml: `
metadata: {type: Secret}
spec:
  data:
    - key: A
      value: one
      value: two
`, wantErr: "already defined"},
		{name: "same key in another case", yaml: `
metadata: {type: Secret}
spec:
  data:
    - {key: A, type: AwsSecretManager, name: s, jsonKey: a, jsonkey: b}
`, wantErr: "field jsonkey not found"},
		{name: "second document", yaml: `
metadata: {type: Secret}
spec: {data: []}
---
spec: {data: [{key: A, value: v}]}
`, wantErr: "single YAML document"},
	}
	for _, tc := range cases {
		_, _, f := parseValues([]byte(tc.yaml))
		require.NotNil(t, f, tc.name)
		assert.Equal(t, "ParseFailed", f.reason, tc.name)
		assert.Contains(t, f.msg, tc.wantErr, tc.name)
	}
}

func TestParseValues_AcceptsKnownKeys(t *testing.T) {

	doc, typ, f := parseValues([]byte(`
metadata:
  type: Secret
  labels: {a: b}
  annotations: {c: d}
spec:
  data:
    - {key: A, value: v}
    - {key: B, type: AwsParameterStore, name: /p, jsonKey: k, withDecryption: false}
    - {key: C, type: NcpSecretManager, name: db-pass, stage: previous}
    - &base {key: D, type: AwsSecretManager, name: n, jsonKey: a}
    - {<<: *base, key: E, jsonKey: z}
    - {key: F, value: on}
    - {key: G, value: 123}
---
`))
	require.Nil(t, f)
	assert.Equal(t, "Secret", typ)
	assert.Equal(t, map[string]string{"a": "b"}, doc.Metadata.Labels)
	require.Len(t, doc.Spec.Data, 7)
	require.NotNil(t, doc.Spec.Data[1].WithDecryption)
	assert.False(t, *doc.Spec.Data[1].WithDecryption)
	assert.Equal(t, "previous", doc.Spec.Data[2].Stage)
	// 따옴표 없는 n, on 도 쓴 그대로의 문자열이다(YAML 1.1 bool 로 바뀌지 않는다).
	assert.Equal(t, "n", doc.Spec.Data[3].Name)
	// 병합 키로 가져온 키를 다시 쓰는 것은 덮어쓰기다(중복 키가 아니다).
	assert.Equal(t, valuesItem{Key: "E", Type: "AwsSecretManager", Name: "n", JSONKey: "z"}, doc.Spec.Data[4])
	assert.Equal(t, "on", doc.Spec.Data[5].Value)
	assert.Equal(t, "123", doc.Spec.Data[6].Value)
}

func TestParseValues_EmptyFileIsInvalidType(t *testing.T) {

	for _, in := range []string{"", "# only a comment\n"} {
		_, _, f := parseValues([]byte(in))
		require.NotNil(t, f, in)
		assert.Equal(t, "InvalidType", f.reason, in)
	}
}

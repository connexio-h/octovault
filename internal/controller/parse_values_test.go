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
`, wantErr: `unknown field "jsonKye"`},
		{name: "removed field", yaml: `
metadata: {type: Secret}
spec:
  data:
    - {key: A, type: NcpSecretManager, name: db-pass, ncpEndpoint: kr-global}
`, wantErr: `unknown field "ncpEndpoint"`},
		{name: "unknown metadata key", yaml: `
metadata: {type: Secret, label: {a: b}}
spec: {data: []}
`, wantErr: `unknown field "label"`},
		{name: "unknown top-level key", yaml: `
metadata: {type: ConfigMap}
spec: {data: []}
extra: 1
`, wantErr: `unknown field "extra"`},
		{name: "duplicate key", yaml: `
metadata: {type: Secret}
spec:
  data:
    - key: A
      value: one
      value: two
`, wantErr: "already set"},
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
    - {key: D, type: AwsSecretManager, name: n, jsonkey: lower}
`))
	require.Nil(t, f)
	assert.Equal(t, "Secret", typ)
	assert.Equal(t, map[string]string{"a": "b"}, doc.Metadata.Labels)
	require.Len(t, doc.Spec.Data, 4)
	require.NotNil(t, doc.Spec.Data[1].WithDecryption)
	assert.False(t, *doc.Spec.Data[1].WithDecryption)
	assert.Equal(t, "previous", doc.Spec.Data[2].Stage)
	// 키 이름은 대소문자를 가리지 않는다(encoding/json). 예전부터 그랬으므로 그대로 둔다.
	assert.Equal(t, "lower", doc.Spec.Data[3].JSONKey)
}

package adapter

import (
	"context"
	"fmt"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8stesting "k8s.io/client-go/testing"
)

func TestNamespaceAdmissionPreflight(t *testing.T) {
	for _, tc := range []struct {
		name string
		mode string
		want bool
	}{
		{"enforced", "deny", true},
		{"missing binding", "allow", false},
		{"RBAC denies all", "rbac", false},
		{"unexpected admission error", "error", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, client := newTestAdapter(t)
			client.PrependReactor("patch", "namespaces", func(action k8stesting.Action) (bool, runtime.Object, error) {
				p := action.(k8stesting.PatchAction)
				body := string(p.GetPatch())
				gr := schema.GroupResource{Resource: "namespaces"}
				if tc.mode == "rbac" {
					return true, nil, apierrors.NewForbidden(gr, testNamespace, fmt.Errorf("RBAC denied"))
				}
				if strings.Contains(body, "d2k.portainer.io/network-") || tc.mode == "allow" {
					return true, nil, nil
				}
				if tc.mode == "error" {
					return true, nil, fmt.Errorf("connection lost")
				}
				return true, nil, apierrors.NewForbidden(gr, testNamespace, fmt.Errorf("ValidatingAdmissionPolicy %s denied request", namespacePolicyName))
			})
			err := a.ValidateNamespaceAdmission(context.Background())
			if (err == nil) != tc.want {
				t.Fatalf("preflight = %v; want success %t", err, tc.want)
			}
		})
	}
}

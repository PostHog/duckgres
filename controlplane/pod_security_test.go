//go:build kubernetes

package controlplane

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
)

func assertRestrictedPodSecurityContext(t *testing.T, pod *corev1.Pod, containerName string) {
	t.Helper()

	psc := pod.Spec.SecurityContext
	if psc == nil || psc.RunAsNonRoot == nil || !*psc.RunAsNonRoot {
		t.Fatalf("pod %s: expected runAsNonRoot=true, got %+v", pod.Name, psc)
	}
	if psc.RunAsUser == nil || *psc.RunAsUser != workerPodUID {
		t.Fatalf("pod %s: expected runAsUser=%d, got %v", pod.Name, workerPodUID, psc.RunAsUser)
	}
	if psc.SeccompProfile == nil || psc.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
		t.Fatalf("pod %s: expected pod seccompProfile RuntimeDefault, got %+v", pod.Name, psc.SeccompProfile)
	}
	if psc.SeccompProfile.LocalhostProfile != nil {
		t.Fatalf("pod %s: expected nil localhostProfile, got %q", pod.Name, *psc.SeccompProfile.LocalhostProfile)
	}

	var container *corev1.Container
	for i := range pod.Spec.Containers {
		if pod.Spec.Containers[i].Name == containerName {
			container = &pod.Spec.Containers[i]
			break
		}
	}
	if container == nil {
		t.Fatalf("pod %s: container %q not found", pod.Name, containerName)
	}

	csc := container.SecurityContext
	if csc == nil || csc.AllowPrivilegeEscalation == nil || *csc.AllowPrivilegeEscalation {
		t.Fatalf("pod %s: expected allowPrivilegeEscalation=false, got %+v", pod.Name, csc)
	}
	if csc.Capabilities == nil || len(csc.Capabilities.Drop) != 1 || csc.Capabilities.Drop[0] != "ALL" {
		t.Fatalf("pod %s: expected capabilities.drop=[ALL], got %+v", pod.Name, csc.Capabilities)
	}
	if len(csc.Capabilities.Add) != 0 {
		t.Fatalf("pod %s: expected no added capabilities, got %v", pod.Name, csc.Capabilities.Add)
	}
}

func TestRuntimeDefaultSeccompProfile(t *testing.T) {
	p1 := runtimeDefaultSeccompProfile()
	p2 := runtimeDefaultSeccompProfile()

	if p1 == nil || p1.Type != corev1.SeccompProfileTypeRuntimeDefault {
		t.Fatalf("seccompProfile = %+v, want RuntimeDefault", p1)
	}
	if p1.LocalhostProfile != nil {
		t.Fatalf("localhostProfile = %v, want nil", p1.LocalhostProfile)
	}
	if p1 == p2 {
		t.Fatal("expected distinct SeccompProfile pointers per call")
	}
}

func TestRestrictedPodSecurityContext(t *testing.T) {
	sc1 := restrictedPodSecurityContext()
	sc2 := restrictedPodSecurityContext()

	if sc1 == nil || sc1.RunAsNonRoot == nil || !*sc1.RunAsNonRoot {
		t.Fatalf("runAsNonRoot = %+v, want true", sc1)
	}
	if sc1.RunAsUser == nil || *sc1.RunAsUser != 1000 {
		t.Fatalf("runAsUser = %v, want 1000", sc1.RunAsUser)
	}
	if sc1.SeccompProfile == nil || sc1.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
		t.Fatalf("seccompProfile = %+v, want RuntimeDefault", sc1.SeccompProfile)
	}
	if sc1 == sc2 || sc1.SeccompProfile == sc2.SeccompProfile {
		t.Fatal("expected distinct PodSecurityContext instances per call")
	}
}

func TestRestrictedContainerSecurityContext(t *testing.T) {
	sc1 := restrictedContainerSecurityContext()
	sc2 := restrictedContainerSecurityContext()

	if sc1 == nil || sc1.AllowPrivilegeEscalation == nil || *sc1.AllowPrivilegeEscalation {
		t.Fatalf("allowPrivilegeEscalation = %+v, want false", sc1)
	}
	if sc1.Capabilities == nil || len(sc1.Capabilities.Drop) != 1 || sc1.Capabilities.Drop[0] != "ALL" {
		t.Fatalf("capabilities = %+v, want drop [ALL]", sc1.Capabilities)
	}
	if len(sc1.Capabilities.Add) != 0 {
		t.Fatalf("capabilities.add = %v, want empty", sc1.Capabilities.Add)
	}
	if sc1 == sc2 || sc1.Capabilities == sc2.Capabilities {
		t.Fatal("expected distinct SecurityContext instances per call")
	}
}

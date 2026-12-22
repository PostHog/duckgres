//go:build kubernetes

package controlplane

import (
	corev1 "k8s.io/api/core/v1"
)

// workerPodUID is the numeric non-root UID used by worker and headroom
// placeholder pods.
const workerPodUID = int64(1000)

// runtimeDefaultSeccompProfile returns the Kubernetes RuntimeDefault seccomp
// profile for pods aligned with the restricted Pod Security Standard.
func runtimeDefaultSeccompProfile() *corev1.SeccompProfile {
	return &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault}
}

// restrictedPodSecurityContext returns the pod-level security context for
// newly created worker and headroom placeholder pods.
func restrictedPodSecurityContext() *corev1.PodSecurityContext {
	return &corev1.PodSecurityContext{
		RunAsNonRoot:   boolPtr(true),
		RunAsUser:      int64Ptr(workerPodUID),
		SeccompProfile: runtimeDefaultSeccompProfile(),
	}
}

// restrictedContainerSecurityContext returns the container-level security
// context for newly created containers, disallowing privilege escalation and
// dropping all Linux capabilities.
func restrictedContainerSecurityContext() *corev1.SecurityContext {
	return &corev1.SecurityContext{
		AllowPrivilegeEscalation: boolPtr(false),
		Capabilities: &corev1.Capabilities{
			Drop: []corev1.Capability{"ALL"},
		},
	}
}

//! Compile and exercise the bounded Kubernetes API client path validation.
const std = @import("std");
const seimbang = @import("seimbang");
const kube = seimbang.kube_client;

test "Kubernetes client type is available to controller builds" {
    _ = kube.Client;
}

test "Kubernetes client rejects control characters in API paths" {
    try std.testing.expectError(error.InvalidKubernetesApiPath, kube.validateApiPath("/api/v1/pods\r\nAuthorization:bad"));
}

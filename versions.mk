# https://github.com/kubernetes-sigs/controller-tools/releases
CONTROLLER_TOOLS_VERSION := v0.21.0
# https://github.com/helm/helm/releases
HELM_VERSION := 4.3.1
# Use a Kubernetes version supported by the minikube version below.
# The patch version may differ from the k8s patch version in go.mod.
KUBERNETES_VERSION := 1.36.4
# https://github.com/kubernetes-sigs/kustomize/releases
KUSTOMIZE_VERSION := v5.8.3
# https://github.com/kubernetes/minikube/releases
MINIKUBE_VERSION := v1.39.0
# https://github.com/protocolbuffers/protobuf/releases
PROTOC_VERSION := 36.2
# https://github.com/rook/rook/releases
ROOK_CHART_VERSION := v1.19.5
# https://quay.io/repository/ceph/ceph
# Ceph version of the e2e Rook cluster.
CEPH_IMAGE_VERSION := v20.2.1
# Ceph version that ceph/Dockerfile builds the custom export-diff from.
CEPH_TAG := v20.2.1
# https://github.com/cybozu-go/mantle/releases
# The first three fields are the Ceph version, and the fourth is the release number.
EXPORT_DIFF_VERSION := 20.2.1.1
# https://github.com/zizmorcore/zizmor/releases
ZIZMOR_VERSION := v1.30.1
# SHA256 checksum of the zizmor's release tarball for verification
ZIZMOR_SHA256 := e65324f4430c2717591937edcec90ccbefaf14c174f8ec9415e03ca875b46e1a
# https://github.com/rhysd/actionlint/releases
ACTIONLINT_VERSION := v1.7.12
# https://github.com/suzuki-shunsuke/ghalint/releases
GHALINT_VERSION := v1.5.6
# https://github.com/golangci/golangci-lint/releases
GOLANGCI_LINT_VERSION := v2.14.0
# https://pkg.go.dev/sigs.k8s.io/kube-api-linter?tab=versions
KUBE_API_LINTER_VERSION := v0.0.0-20261030144752-d90122c89087
# https://github.com/cert-manager/cert-manager/releases
CERT_MANAGER_VERSION := v1.21.2

# Tools versions which are defined in go.mod
SELF_DIR := $(dir $(lastword $(MAKEFILE_LIST)))
CONTROLLER_RUNTIME_VERSION := $(shell awk '$$1 == "sigs.k8s.io/controller-runtime" {print substr($$2, 2)}' $(SELF_DIR)/go.mod)
GINKGO_VERSION := $(shell awk '$$1 == "github.com/onsi/ginkgo/v2" {print $$2}' $(SELF_DIR)/go.mod)
PROTOC_GEN_DOC_VERSION := $(shell awk '$$1 == "github.com/pseudomuto/protoc-gen-doc" {print substr($$2, 2)}' $(SELF_DIR)/go.mod)
PROTOC_GEN_GO_GRPC_VERSION := $(shell awk '$$1 == "google.golang.org/grpc/cmd/protoc-gen-go-grpc" {print substr($$2, 2)}' $(SELF_DIR)/go.mod)
PROTOC_GEN_GO_VERSION := $(shell awk '$$1 == "google.golang.org/protobuf" {print substr($$2, 2)}' $(SELF_DIR)/go.mod)
MOCKGEN_VERSION := $(shell awk '$$1 == "go.uber.org/mock" {print $$2}' $(SELF_DIR)/go.mod)

ENVTEST_KUBERNETES_VERSION := $(shell echo $(KUBERNETES_VERSION) | cut -d "." -f 1-2).0

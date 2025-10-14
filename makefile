SHELL := /bin/bash

#expvarmon -ports=":4000" -vars="build,requests,goroutines,errors,panics,mem:memstats.Alloc"

run:
	go run app/services/trace-api/main.go

# Building containers
VERSION := 1.0

all: trace

trace:
	docker build \
		-f iac/docker/trace-api.dockerfile \
		-t trace-api-amd64:$(VERSION) \
		--build-arg BUILD_REF=$(VERSION) \
		--build-arg BUILD_DATE=`date -u +"%Y-%m-%dT%H:%M:%SZ"` \
		.


test:
	go test -count=1 ./...
	staticcheck -checks=all ./...
	govulncheck ./...

#--------------------------------------------------------------------------------------------------------------------
# Modules support

deps-reset:
	git checkout -- go.mod
	go mod tidy
	go mod vendor

tidy:
	go mod tidy
	go mod vendor

deps-upgrade:
	go get -u -v ./...
	go mod tidy
	go mod vendor

deps-cleancache:
	go clean -modcache

list:
	go list -mod=mod all
#--------------------------------------------------------------------------------------------------------------------
# Docker support

docker-down:
	docker rm -f $(shell docker ps -aq)

docker-clean:
	docker system prune -f

docker-kind-logs:
	docker logs -f $(KIND_CLUSTER)-control-plane

#--------------------------------------------------------------------------------------------------------------------
# Running from within k8s/kind

KIND_CLUSTER := mvs-starter-cluster

# For full Kind v0.15 release notes: https://github.com/kubernetes-sigs/kind/releases/tag/v0.15.0
# The image used below was copied by the above link and supports both amd64 and arm64.

kind-up:
	kind create cluster \
		--image kindest/node:v1.25.0@sha256:428aaa17ec82ccde0131cb2d1ca6547d13cf5fdabcc0bbecf749baa935387cbf \
		--name $(KIND_CLUSTER) \
		--config iac/k8s/kind/kind-config.yaml
	kubectl config set-context --current --namespace=trace-system

kind-down:
	kind delete cluster --name $(KIND_CLUSTER)

kind-load:
	cd iac/k8s/kind/trace-pod; kustomize edit set image trace-api-image=trace-api-amd64:$(VERSION)
	kind load docker-image trace-api-amd64:$(VERSION) --name $(KIND_CLUSTER)

kind-apply:
	kustomize build iac/k8s/kind/zipkin-pod | kubectl apply -f -
	kubectl wait --namespace=zipkin-system --timeout=120s --for=condition=Available deployment/zipkin-pod
	kustomize build iac/k8s/kind/trace-pod | kubectl apply -f -

kind-services-delete:
	kustomize build iac/k8s/kind/trace-pod | kubectl delete -f -
	kustomize build zarf/k8s/kind/zipkin-pod | kubectl delete -f -

kind-restart:
	kubectl rollout restart deployment trace-pod

kind-update: all kind-load kind-restart

kind-update-apply: all kind-load kind-apply

kind-logs:
	kubectl logs -l app=trace --all-containers=true -f --tail=100

kind-logs-trace:
	kubectl logs -l app=trace --all-containers=true -f --tail=100 | go run util/logfmt/main.go -service=TRACE-API

kind-status:
	kubectl get nodes -o wide
	kubectl get svc -o wide
	kubectl get pods -o wide --watch --all-namespaces

kind-status-trace:
	kubectl get pods -o wide --watch --namespace=trace-system

kind-describe:
	kubectl describe nodes
	kubectl describe svc
	kubectl describe pod -l app=trace

kind-describe-deployment:
	kubectl describe deployment trace-pod

kind-describe-replicaset:
	kubectl get rs
	kubectl describe rs -l app=trace

kind-events:
	kubectl get ev --sort-by metadata.creationTimestamp

kind-events-warn:
	kubectl get ev --field-selector type=Warning --sort-by metadata.creationTimestamp

kind-context-trace:
	kubectl config set-context --current --namespace=trace-system

kind-shell:
	kubectl exec -it $(shell kubectl get pods | grep trace | cut -c1-26) --container trace-api -- /bin/sh
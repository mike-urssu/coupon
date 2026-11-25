#!/usr/bin/env bash
# 앱 이미지 2개를 빌드해 ghcr.io에 push하고, k8s/coupon/kustomization.yaml의 이미지 태그를 바꾼다.
# 사전 준비: docker login ghcr.io (write:packages 토큰)
# 사용: bash scripts/build-push.sh
set -euo pipefail
cd "$(dirname "$0")/.."

REGISTRY=ghcr.io/mike-urssu
MODULES=(coupon-api coupon-consumer)
KUSTOMIZATION=k8s/coupon/kustomization.yaml

# 이미지 태그는 git 커밋 해시다. 커밋하지 않은 변경이 섞이면 태그와 실제 코드가 어긋난다.
if [ -n "$(git status --porcelain)" ]; then
  echo "커밋하지 않은 변경이 있습니다. 먼저 커밋하세요:"
  git status --short
  exit 1
fi
TAG=$(git rev-parse --short HEAD)
echo "== 태그: $TAG"

echo "== bootJar"
./gradlew $(printf ':%s:bootJar ' "${MODULES[@]}")

for m in "${MODULES[@]}"; do
  echo "== $m"
  # 맥북(Apple Silicon)과 클러스터 노드가 모두 arm64라서 그대로 빌드한다
  docker build --platform linux/arm64 --build-arg MODULE="$m" -t "$REGISTRY/$m:$TAG" .
  docker push "$REGISTRY/$m:$TAG"
done

# kustomization.yaml의 newTag를 이번 태그로 바꾼다 (macOS sed)
sed -i '' -E "s/^( +newTag: ).*/\1$TAG/" "$KUSTOMIZATION"

echo
echo "완료. 태그 변경을 커밋하세요:"
echo "  git commit -am \"deploy: $TAG\" && git push"

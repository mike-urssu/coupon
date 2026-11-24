#!/usr/bin/env bash
# k8s 노드 공통 설정 (cp-1, worker-1, worker-2 모두 실행).
# 사용: [맥미니] limactl copy infra/node/setup-node.sh <VM>:/tmp/
#       [VM]    sudo bash /tmp/setup-node.sh
# 여러 번 실행해도 같은 결과가 되도록 작성했다.
set -euo pipefail
[ "$(id -u)" -eq 0 ] || { echo "root로 실행하세요: sudo bash $0"; exit 1; }

K8S_MINOR=v1.36                       # 한 단계 낮게 설치하고, 나중에 1.37 업그레이드를 실습한다
export DEBIAN_FRONTEND=noninteractive  # apt 설치 중 대화형 질문을 막는다
export NEEDRESTART_MODE=a              # Ubuntu 24.04 needrestart의 "서비스 재시작할까요?" 질문을 자동 처리

echo "== 1. 커널 모듈"
# overlay: 컨테이너 이미지 레이어를 겹쳐 쓰는 파일시스템 (containerd가 사용)
# br_netfilter: 리눅스 브리지를 지나는 Pod 트래픽에도 iptables 규칙을 적용 (kube-proxy, Calico가 사용)
cat > /etc/modules-load.d/k8s.conf <<EOF
overlay
br_netfilter
EOF
modprobe overlay
modprobe br_netfilter

echo "== 2. sysctl"
# bridge-nf-call-*: 위 br_netfilter를 실제로 켠다
# ip_forward: 노드가 Pod 사이 패킷을 전달(라우팅)하도록 허용
cat > /etc/sysctl.d/k8s.conf <<EOF
net.bridge.bridge-nf-call-iptables  = 1
net.bridge.bridge-nf-call-ip6tables = 1
net.ipv4.ip_forward                 = 1
EOF
sysctl --system > /dev/null

echo "== 3. swap 끄기"
# kubelet은 기본적으로 swap이 켜져 있으면 시작하지 않는다 (메모리 보장 계산이 틀어지므로).
# Ubuntu 클라우드 이미지에는 원래 swap이 없지만 확실히 해 둔다.
swapoff -a
sed -i '/\sswap\s/ s/^#*/#/' /etc/fstab

echo "== 4. containerd (컨테이너 런타임)"
# Ubuntu 기본 저장소의 containerd는 1.7이라서 Docker 저장소의 containerd.io(2.x)를 쓴다.
apt-get update -q
apt-get install -y -q ca-certificates curl gpg
install -m 0755 -d /etc/apt/keyrings
curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
chmod a+r /etc/apt/keyrings/docker.asc
echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/ubuntu $(. /etc/os-release && echo "$VERSION_CODENAME") stable" \
  > /etc/apt/sources.list.d/docker.list
apt-get update -q
apt-get install -y -q containerd.io

# containerd.io 패키지의 기본 설정은 CRI 플러그인을 끈다(Docker용). 전체 기본 설정으로 다시 만든다.
mkdir -p /etc/containerd
containerd config default > /etc/containerd/config.toml
# cgroup 드라이버를 systemd로 맞춘다. kubelet과 containerd가 다른 드라이버를 쓰면 리소스 관리가 꼬인다.
sed -i 's/SystemdCgroup = false/SystemdCgroup = true/' /etc/containerd/config.toml
grep -q 'SystemdCgroup = true' /etc/containerd/config.toml || { echo "SystemdCgroup 설정 실패"; exit 1; }
systemctl enable containerd
systemctl restart containerd

# crictl(컨테이너 디버깅 CLI)이 containerd를 바로 찾도록 지정
cat > /etc/crictl.yaml <<EOF
runtime-endpoint: unix:///run/containerd/containerd.sock
image-endpoint: unix:///run/containerd/containerd.sock
EOF

echo "== 5. kubelet, kubeadm, kubectl ${K8S_MINOR}"
curl -fsSL "https://pkgs.k8s.io/core:/stable:/${K8S_MINOR}/deb/Release.key" \
  | gpg --dearmor --yes -o /etc/apt/keyrings/kubernetes-apt-keyring.gpg
echo "deb [signed-by=/etc/apt/keyrings/kubernetes-apt-keyring.gpg] https://pkgs.k8s.io/core:/stable:/${K8S_MINOR}/deb/ /" \
  > /etc/apt/sources.list.d/kubernetes.list
apt-get update -q
apt-get install -y -q kubelet kubeadm kubectl
# apt upgrade로 버전이 몰래 올라가지 않게 고정한다. 업그레이드는 kubeadm 절차로만 한다.
apt-mark hold kubelet kubeadm kubectl
systemctl enable kubelet

echo "== 6. kubelet 노드 IP 고정"
# VM에는 Lima 내부 NAT(eth0, 모든 VM이 같은 192.168.5.15)와 LAN(lima0)이 있다.
# 지정하지 않으면 kubelet이 eth0 주소를 노드 IP로 잡아 노드 간 통신이 깨진다.
NODE_IP=$(ip -4 -o addr show lima0 | awk '{print $4}' | cut -d/ -f1)
[ -n "$NODE_IP" ] || { echo "lima0에 IP가 없습니다"; exit 1; }
echo "KUBELET_EXTRA_ARGS=--node-ip=${NODE_IP}" > /etc/default/kubelet
systemctl restart kubelet

echo
echo "완료: $(hostname)  node-ip=${NODE_IP}"
echo "  containerd: $(containerd --version | awk '{print $3}')"
echo "  kubeadm:    $(kubeadm version -o short)"
echo "  (kubelet은 kubeadm init/join 전까지 재시작을 반복하는 것이 정상)"

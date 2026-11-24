# 클러스터 운영 빠른 참조

맥미니(M4, 32GB)의 Lima VM 3대 위에 kubeadm으로 만든 실습 클러스터다.
구축 과정 전체는 `docs/superpowers/plans/2026-11-23-m2-cluster.md`에 있다.

## 노드

| 노드 | Lima 인스턴스 | IP (공유기 DHCP 예약) | CPU / 메모리 | 역할 |
|---|---|---|---|---|
| lima-cp-1 | cp-1 | 172.30.1.19 | 2 / 4GiB | control plane (일반 Pod 배치 안 됨) |
| lima-worker-1 | worker-1 | 172.30.1.78 | 4 / 10GiB | worker |
| lima-worker-2 | worker-2 | 172.30.1.57 | 4 / 10GiB | worker |

- Kubernetes v1.36.6, containerd 2.4.2, Calico v3.33.1, Ubuntu 24.04
- Pod CIDR `10.244.0.0/16`, Service CIDR `10.96.0.0/12`
- HTTP 입구: Traefik NodePort `http://<아무 노드 IP>:30080`

## 시작과 정지 (맥미니)

```bash
# 시작: control plane 먼저 (워커 kubelet이 API 서버에 붙어야 하므로)
limactl start cp-1 && limactl start worker-1 && limactl start worker-2

# 정지: 역순
limactl stop worker-2 && limactl stop worker-1 && limactl stop cp-1

limactl list
```

- colima와 동시에 켜지 않는다. VM 24GiB + colima 16GiB가 32GiB를 넘는다 (`colima stop`).
- 맥미니 잠자기는 꺼 둔다 (`pmset -g`로 `sleep 0` 확인).
- 재시작하면 Pod는 같은 이름으로 다시 뜨지만 컨테이너가 새로 시작돼서 Pod IP가 바뀐다. 정상이다.

## 맥북에서 접속

```bash
export KUBECONFIG=~/.kube/coupon.conf   # ~/.zshrc에 넣어 두면 편하다
kubectl get nodes -o wide
```

- `~/.kube/coupon.conf`는 클러스터 관리자 권한 파일이다. `chmod 600`을 유지하고, git이나 채팅에 올리지 않는다.
- 레포 상대 경로(`infra/...`)를 쓰는 명령은 `~/projects/coupon`에서 실행한다.

### 집 안 / 집 밖

| 위치 | 경로 | 확인 |
|---|---|---|
| 집 안 | 공유기 LAN 직접 또는 Tailscale | `route -n get 172.30.1.19 \| grep interface` |
| 집 밖 | Tailscale (맥미니가 VM 3개 IP를 `/32`로 광고) | 같은 명령 → `utun*` |

- 부하 테스트는 집 안에서 Tailscale 경로를 끄고 한다: `tailscale set --accept-routes=false` (끝나면 `=true`)
- VM IP가 바뀌면 Tailscale 경로, API 서버 인증서, kubeconfig가 모두 어긋난다. 공유기 DHCP 예약(`http://172.30.1.254`)을 유지한다.
- 맥미니 경로 광고 확인: `[맥미니] tailscale debug prefs | grep -A4 AdvertiseRoutes`

## 파일

| 파일 | 용도 | 적용 |
|---|---|---|
| `lima/k8s-node.yaml` | VM 공통 정의 (생성 시 1회 사용) | `limactl create --name <이름> --cpus N --memory N --tty=false infra/lima/k8s-node.yaml` |
| `node/setup-node.sh` | 커널, containerd, kubelet/kubeadm 설치 | `limactl copy ... <VM>:/tmp/` → `sudo bash /tmp/setup-node.sh` |
| `kubeadm/kubeadm-config.yaml` | control plane 초기화 | cp-1에서 `envsubst` 후 `kubeadm init --config` |
| `calico/custom-resources.yaml` | Pod 네트워크 설정 | `kubectl create -f` (operator 설치 후) |
| `traefik/values.yaml` | HTTP 입구 (NodePort) | `helm install traefik traefik/traefik --version 42.4.1 -n traefik --create-namespace -f ...` |
| `smoke/whoami.yaml` | 동작 확인용 테스트 앱 | `kubectl apply -f` → `curl http://172.30.1.78:30080/` |

## 자주 쓰는 확인

```bash
kubectl get nodes -o wide                 # 3개 Ready, INTERNAL-IP가 172.30.1.x
kubectl top nodes                         # metrics-server
kubectl get tigerastatus                  # Calico 상태
kubectl get pods -A | grep -v Running     # 문제 있는 Pod만
```

- Pod가 `Pending`에서 멈추면 `kubectl describe pod <이름>`의 Events에서 스케줄 실패 이유를 본다.
- 워커를 새로 붙일 때 join 명령: `[맥미니] limactl shell cp-1 sudo kubeadm token create --print-join-command`

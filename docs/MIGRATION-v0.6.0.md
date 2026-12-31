# Sandbox Manager v0.6.0 部署指南

這份指南適用於 Sandbox Manager 搭配 sandbox-service v0.9.0 的部署。範例讓 Multica 看得到兩種 sandbox runtime，並把 sandbox 容量限制在 `ns-a` 15 個 Pod、`ns-b` 5 個 Pod。

### 既有部署升級

先保留每個 namespace 的 Kubernetes `ResourceQuota`，暫停新流量並排空建立中的請求。sandbox-service 的 control 請採 `Recreate` 或等效切換，等舊副本和預熱程序完全停止才啟動新版。確認資料庫已套用 0008、0009，逐一確認 control 與 gateway 的版本和就緒狀態，再於各 namespace 試建 Pod。回退時保留兩個 migration。詳見[服務端升級與回退](https://github.com/Comet0322/sandbox-service/blob/v0.9.0/docs/DEPLOYMENT.md#pod-admission-upgrade)。

停止舊 Manager 並確認沒有未完成的交付。先沿用原先單池設定驗證舊任務，再依下方步驟啟用多池。Manager 會套用 00004、00005。切換前後請沿用相同的帳號、instance、資料庫、加密金鑰與既有 daemon ID。回退前先排空新增的池並核對待確認的建立請求，詳見[切換步驟](RUNTIME-POOLS.md#migration-and-rollback)。

| sandbox-service runtime | 允許放置的 namespace | Manager warm／max | Multica 顯示的機器名稱 |
| --- | --- | --- | --- |
| `multica-locked` | `ns-a` | 2／15 | `Managed Sandbox`、`Managed Sandbox Clean` |
| `multica-tools` | `ns-b` | 1／5 | `Tools` |

`runtime` 指 sandbox-service 的實際 Pod 池。`daemons[]` 決定 Manager 在 Multica 註冊的入口、顯示名稱與重用規則。同一個 runtime 下的 `pool` 和 `clean` 共用同一池與容量。`pool` 可重用同 workspace 的合格空閒 Pod。`clean` 以乾淨 Pod 開始新工作。

## 1. 設定 sandbox-service 的 namespace 與 runtime

在 `ns-a`、`ns-b` 各部署 sandbox-service 的 namespace bundle，包含 Role、RoleBinding、Pod 的 owner Deployment 和 NetworkPolicy。用 service v0.9.0 的 `deploy/namespace/render.sh <sandbox-namespace> <service-namespace>`，帶入現有 service instance、ServiceAccount 和各 runtime 的 egress 檔。控制服務、gateway 和 Manager 放在工作池以外的 namespace。 [sandbox-service 部署指南](https://github.com/Comet0322/sandbox-service/blob/v0.9.0/docs/DEPLOYMENT.md#2-prepare-each-sandbox-namespace)

將以下設定合併到現有 sandbox-service `config.yaml`。保留資料庫、現有 clients、解密金鑰、egress 及其他 runtime。編號 42 是示例，請用比服務目前已發佈版本更高的 `runtimes_version`。相對路徑以 `config.yaml` 所在的目錄為準。

```yaml
runtimes_version: 42

namespaces:
  - name: ns-a
    soft_cap: 15
    owner: deployment/sandbox-pods
  - name: ns-b
    soft_cap: 5
    owner: deployment/sandbox-pods

clients:
  sandbox-manager:
    key_file: /etc/sandbox-service-secrets/client-manager
    lifecycle_scope_key: sandbox-manager/instance
    runtimes: [multica-locked, multica-tools]
    default_runtime: multica-locked

runtimes:
  multica-locked:
    template: multica-locked-pod.yaml
    execd: workload
    start: on_bind
    infra_egress: egress-multica-locked.yaml
    namespaces: [ns-a]
    warm: 0
    max: 15
    snapshot:
      volume: home
      include: [workspaces, .claude, .cache, .config]
      exclude: [.multica, tmp, .claude/skills]
      max_size: 1Gi
  multica-tools:
    template: multica-tools-pod.yaml
    execd: workload
    start: on_bind
    infra_egress: egress-multica-tools.yaml
    namespaces: [ns-b]
    warm: 0
    max: 5
    snapshot:
      volume: home
      include: [workspaces, .claude, .cache, .config]
      exclude: [.multica, tmp, .claude/skills]
      max_size: 1Gi
```

以實際的 Pod 模板、home volume 和 egress 檔取代範例。兩個模板都要執行 Multica daemon、安裝該池要提供的 agent CLI，並透過 `SANDBOX_MANAGER_URL` 連到 Manager 的 Pod listener。保留原有的 snapshot 隔離與 egress 規則。若 runtime 依部署政策使用模型 gateway，在該 runtime 設定 `model_egress: true`，並配置對應的 namespace 網路規則。修改 `runtimes` 之後，要在每個 service replica 的 `/v1/admin/runtimes` 確認 `version` 與 `newest` 已一致。 [公司 locked 範例](../deploy/company/sandbox-service/config.yaml) · [更新 runtime 設定](https://github.com/Comet0322/sandbox-service/blob/v0.9.0/docs/DEPLOYMENT.md#changing-runtimes-and-rolling-out)

- `runtimes.<name>.namespaces` 是這個 runtime 可以放置 Pod 的清單，順序是新建 Pod 的嘗試順序。前一個 namespace 已滿或被標為不可用時，service 嘗試後面的 namespace。
- `namespaces[].soft_cap` 是單一 sandbox-service instance 的放置上限。多個 instance 或其他工作共用同一 namespace 時，硬上限仍由下面的 `ResourceQuota` 執行。
- service 的 `warm` 預建未分配 Pod。範例設為 0，預熱由 Manager 的 `warm` 目標處理。任一層的 warm Pod 都會占用 namespace 配額。
- 保留同一個 `SANDBOX_SERVICE_INSTANCE`、client key 及資料庫。啟用 `lifecycle_scope_key` 前，依遷移順序停妥舊 Manager 並結清舊請求。新 Manager 的兩個 replica 用相同設定、共享一個派工資料庫。 [Manager 的 runtime 遷移順序](RUNTIME-POOLS.md#migration-and-rollback)

## 2. 設定 namespace 的硬上限

在兩個工作 namespace 都套用 `ResourceQuota`。若已經有配額，直接把欄位合併進現有設定。把範例存成 `sandbox-namespace-quota.yaml`，由有 namespace 配額管理權限的人套用。

```yaml
apiVersion: v1
kind: ResourceQuota
metadata:
  name: sandbox-capacity
  namespace: ns-a
spec:
  hard:
    pods: "15"
---
apiVersion: v1
kind: ResourceQuota
metadata:
  name: sandbox-capacity
  namespace: ns-b
spec:
  hard:
    pods: "5"
```

```sh
kubectl apply -f sandbox-namespace-quota.yaml
```

`pods` 計算整個 namespace 中未進入終態的 Pod，包含 warm、啟動中、工作中及仍在存活的 idle Pod。只有快照的暫停 sandbox 不佔 Pod 格數。回收中的 Pod 何時釋出配額，以 quota 的 `status.used` 為準。其他 Deployment 若在同 namespace，也會共用這個上限。 [Kubernetes ResourceQuota](https://kubernetes.io/docs/concepts/policy/resource-quotas/)

若公司也要求總 CPU 和記憶體上限，在同一份配額的 `spec.hard` 加入 `requests.cpu`、`requests.memory`、`limits.cpu`、`limits.memory`。下表只示範換算，假設 Kubernetes 對每顆 Pod 的有效記帳是 requests 1 CPU／1 GiB、limits 2 CPU／2 GiB。

| namespace | `pods` | `requests.cpu` | `requests.memory` | `limits.cpu` | `limits.memory` |
| --- | ---: | ---: | ---: | ---: | ---: |
| `ns-a` | `"15"` | `"15"` | `"15Gi"` | `"30"` | `"30Gi"` |
| `ns-b` | `"5"` | `"5"` | `"5Gi"` | `"10"` | `"10Gi"` |

請依實際模板渲染後的 Pod 設定和公司預算換算，包含 sidecar、init container 及其他預設注入項目。公司 locked 範例本來只有 CPU request；若 quota 也限制 `limits.cpu`，先在對應模板明確設定 CPU limit，或由 `LimitRange` 補入預設值。每個容器可在 Pod 模板填 `resources.requests` 和 `resources.limits`，也可由 namespace 的 `LimitRange` 補預設值。`ResourceQuota` 檢查整個 namespace 的資源申報上限，容器執行期的 CPU 和記憶體上限由各容器的 `resources.limits` 執行。資源配額較緊時，Pod 數可能在到 15 或 5 之前就達到 CPU 或記憶體上限。 [Kubernetes ResourceQuota](https://kubernetes.io/docs/concepts/policy/resource-quotas/) · [Kubernetes LimitRange](https://kubernetes.io/docs/concepts/policy/limit-range/)

## 3. 設定 Manager，讓 Multica 看得到各 runtime

在公司 overlay 的 `manager.env` 設定下列值。保留現有的 `MULTICA_SERVER_URL`、Manager 部署及 Secret。將 `SANDBOX_SERVICE_URL` 指向實際 service。下例用一整行 JSON 給 Kustomize 的 env 檔。

```dotenv
SANDBOX_SERVICE_URL=http://sandbox-service.sandbox-system.svc:8080
SANDBOX_SERVICE_INSTANCE=sandbox-manager
SANDBOX_SERVICE_FENCING=required
SANDBOX_POOL_RUNTIME_VISIBILITY=public
SANDBOX_SERVICE_RUNTIME=
SANDBOX_RUNTIMES=
SANDBOX_WARM_PODS=
SANDBOX_MAX_PODS=
SANDBOX_MANAGER_NAME=
SANDBOX_MANAGER_DEVICE_NAME=
SANDBOX_MANAGER_CLEAN_NAME=
SANDBOX_MANAGER_CLEAN_DEVICE_NAME=
SANDBOX_POOLS=[{"runtime":"multica-locked","warm":2,"max":15,"daemons":[{"id":"pool","name":"Managed Sandbox","reuse":"pool"},{"id":"clean","name":"Managed Sandbox Clean","reuse":"clean"}]},{"runtime":"multica-tools","warm":1,"max":5,"daemons":[{"id":"tools","name":"Tools","reuse":"clean"}]}]
```

- 空值會覆蓋公司 base ConfigMap 的舊值。啟用 `SANDBOX_POOLS` 時，保留例中的空值，避免同時套用單一池的舊配置。沿用舊配置的部署可以讓 `SANDBOX_POOLS` 保持未設定。
- 每個 `runtime` 名稱都要和 service 的定義、client allowlist 一致。`id` 在 Manager 內要唯一。既有 `pool` 和 `clean` 留在同一個原 runtime，沿用既有 daemon ID。只改顯示名稱時維持 `id`。`warm` 至少為 1 且不大於該池的 `max`，Manager 會等對應的 Pod daemon 註冊後才知道可提供哪些 agent CLI。
- Manager 的 bot 帳號需加入要供應的 Multica workspace，並用該帳號的 PAT 連線。`public` 讓該 workspace 的成員選用已註冊的 runtime。若設成 `private`，由 runtime 擁有者依需求分享。保留必要的 `SANDBOX_PROVIDERS` 設定，讓映像中的 agent CLI 能被註冊。
- 用同一份 overlay 更新 Manager 的所有 replica。變更路由或 pool 配置前，依遷移指南先暫停派工、結清在途操作，再以一致設定啟動。從 Manager repo 根目錄用 `kubectl apply -k deploy/company/overlays/your-site` 套用自己的 overlay。 [Manager Runtime Pools](RUNTIME-POOLS.md)

### 同一個 runtime 跨兩個 namespace

如果要用同一個 `multica-locked` 池共用 20 格，Manager 的 `SANDBOX_POOLS` 改成一個條目，該 runtime 的 `max` 設 20，保留要顯示的 daemon ID。sandbox-service 維持相同的 15／5 soft cap 和 Kubernetes quota，對 `multica-locked` 設定 `namespaces: [ns-a, ns-b]`、`max: 20`。更新後提高 `runtimes_version`。這樣新 Pod 先嘗試 `ns-a`，滿了再用 `ns-b`。namespace 數量不會增加 Multica 的 runtime 入口。另見[單池雙 namespace 的完整範例](SHARED-NAMESPACES.md)。

若讓多種 runtime 共用同一個 namespace，該 namespace 的 ResourceQuota 會把這些 runtime 的 Pod 一起算。若要分別保住 15 格與 5 格，使用上面各 runtime 專屬一個 namespace 的配置。

## 4. 驗證部署

1. **service。** 確認每個 replica 的 runtime set 版本一致，client 可用兩種 runtime，且兩個 namespace 的健康狀態正常。確認 namespace 中的 Pod 模板、egress 和 Manager 連線都可用。
2. **Manager。** 確認兩個 replica Ready，再對 leader 的本機管理端口做 port-forward，查 inventory 的 `pools[]`。將下列 pod 名換成真正的 leader。公司部署指南有 `/readyz` 的辨識方式。

   ```sh
   kubectl -n multica get pods -l app.kubernetes.io/name=sandbox-manager
   kubectl -n multica rollout status deploy/sandbox-manager
   leader_pod=sandbox-manager-xxxxx
   kubectl -n multica port-forward "pod/${leader_pod}" 8791:8791
   ```

   在另一個終端機查詢各池的容量、warm 與啟動中 Pod 數。管理埠回傳 follower 時，改連它指出的 leader。

   ```sh
   curl -fsS http://127.0.0.1:8791/v1/inventory |
     jq '.pools[] | {runtime, warm_target, warm, starting, live_pods, max_pods}'
   ```
3. **Multica。** 在同一個 workspace 開啟 agent 設定的 Runtime 選擇器。等對應 daemon 註冊後，能選到例如 `<agent CLI> (Managed Sandbox)`、`<agent CLI> (Managed Sandbox Clean)` 和 `<agent CLI> (Tools)`。每個 runtime 各派一個測試 issue，確認它跑在對應的 sandbox-service runtime 與允許的 namespace。若某一個看不到，先查該池是否有 daemon 註冊、bot 是否在該 workspace、visibility 與 provider 過濾設定。
4. **配額。** 確認 admission 使用的 Hard 和 Used。在驗收環境以不同 issue 佔滿每個池，確認 `ns-a` 最多 15、`ns-b` 最多 5。滿載後再送工作，確認工作等到對應池有可用名額再執行。單 runtime 跨兩個 namespace 時，也測 `ns-a` 滿後能使用 `ns-b`。

   ```sh
   kubectl -n ns-a describe resourcequota sandbox-capacity
   kubectl -n ns-b describe resourcequota sandbox-capacity
   ```

v0.9.0 在 control 副本之間協調建立請求，等待刪除中的 Pod 釋位，並在確認名額釋出或到達重試時間時重新嘗試。若尚未補位，依序核對 Kubernetes 配額用量、service 待確認的建立請求、Pod 就緒與 daemon 註冊。預熱中的 Pod 也會占用名額。詳見[配額實測](https://github.com/Comet0322/sandbox-service/blob/v0.9.0/docs/evidence/quota-recovery.md)與[公司部署驗證](../deploy/company/README.md)。

## 5. 草稿 77d1d9f 的實測紀錄

在私有 kind 內使用 Multica v0.11.0 與 sandbox-service v0.8.0。以下來自同一 workspace 的 Multica `GET /api/runtimes`，ID 只列尾碼。

| Multica Runtime 顯示名稱 | Runtime ID 尾碼 | Provider | 狀態 | Sandbox Service 背後的池 |
| --- | --- | --- | --- | --- |
| `Claude (E2E 00392251)` | `9f14317d` | `claude` | `online` | `multica` |
| `Claude (E2E 00392251 Clean)` | `23d8fbdc` | `claude` | `online` | `multica` |
| `Claude (Locked)` | `da579926` | `claude` | `online` | `multica-locked` |

透過工作 lease 找到實際 sandbox，服務的 `extensions.runtime` 分別為 `multica` 與 `multica-locked`。當 `multica` 池滿載時，`Locked` 的工作仍在另一個池完成。這次使用真實 Multica 後端、sandbox-service 和 kind Pod，同時用開發測試 agent、測試模板及測試網路政策驗證註冊與路由。

雙池整合測試 3／3 通過。重啟 Manager 後，三個 runtime ID 尾碼與上表一致，全部仍為 `online`。前兩個顯示名此時為 `Claude (Incumbent)`、`Claude (Incumbent Clean)`，第三個仍為 `Claude (Locked)`。原 issue 新派的工作也在 `multica-locked` 完成。

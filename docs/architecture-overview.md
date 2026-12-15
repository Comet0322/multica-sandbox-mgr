```mermaid
flowchart BT
    subgraph PEOPLE["人員入口"]
        U["團隊成員"]
        O["維運人員"]
    end

    subgraph DOWN["Gateway 下游服務"]
        GL["GitLab"]
        LL["LiteLLM"]
        H["HTTP MCP"]
    end

    subgraph ORCH["任務編排層"]
        M["Multica 平台<br/>security/v0.11.0"]
        DB[("Multica DB")]
    end

    subgraph EXEC["派工與存取控制"]
        SM["Sandbox Manager<br/>main"]

        subgraph GW["獨立部署的 Gateway"]
            G["Git Gateway"]
            L["LLM Gateway"]
            C["MCP Gateway"]
        end

        V["View API"]
    end

    subgraph INFRA["沙箱基礎設施"]
        SS["Sandbox Service<br/>main"]
        P["Sandbox Pod<br/>Multica daemon + agent"]
        P -.-|"供應 Pod、注入 pod token"| SS
    end

    M <-->|"Web 工作台：指派任務、查看進度"| U
    SM <-->|"管理 API：port-forward 至 loopback :8791"| O
    DOWN ~~~ PEOPLE
    ORCH ~~~ PEOPLE

    SM -->|"Multica API：領任務、回報"| M
    P <-->|"daemon :8790／Multica CLI 轉送"| SM
    SS <-->|"OpenSandbox 相容 API（/v1）"| SM

    P -->|"Git／模型呼叫／MCP"| GW
    GW -.->|"各自帶 task token 查詢"| V
    V -.->|"查詢身分與權限"| DB

    G --> GL
    L --> LL
    C --> H
```

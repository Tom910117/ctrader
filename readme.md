# High-Availability cTrader OpenAPI Go SDK & Execution Architecture

本專案針對開源 `diegobernardes/ctrader` Go SDK 進行底層併發與連線生命週期重構，徹底解決實盤高頻交易環境下 TCP 斷線引發的**自我等待死鎖（Self-Wait Deadlock）**、**多協程 Map 競態條件（Data Race）**，以及**斷線重連後交易帳號授權遺失**等穩定性痛點。

同時，本文件亦收錄基於此 SDK 建構之實盤自動化交易與風控守護進程 **`ctrader-nexus`** 的系統架構設計（為保護專有交易策略與風控參數，上層業務倉庫維持 Private，核心通訊層則於本倉庫完整開源）。

---

## Part 1: Core SDK Architecture (`ctrader` — Open Source)

針對原生 SDK 在 `receive()` 與 `keepalive()` 協程內部同步呼叫 `Stop()` 所導致的 `sync.WaitGroup` 循環等待死鎖，本架構導入**非阻塞事件通道（Buffered Channel）＋ 獨立常駐監督協程（Supervisor Goroutine）**，將連線清理、在途請求釋放與雙重重新授權收斂至單一生命週期狀態機：

```mermaid
flowchart LR
    APP(("Trading Application")) -->|"Command[Req, Res]()"| CMD["Command Helper<br/>[ctrader.go]<br/>(Generics & Protobuf Mapping)"]
    CMD -->|"sendRequest(ctx, req)"| CLI["Client Session Core<br/>[client.go]<br/>(RWMutex Transport + Request Registry)"]
    CLI <-->|"TLS Framing & Read/Write"| TCP["TCP Transport<br/>[transport_tcp.go]"]
    TCP <-->|"Persistent TLS Protobuf"| API{{"cTrader OpenAPI Server"}}

    subgraph Supervisor ["Fault-Tolerant Reconnect Lifecycle (client.go)"]
        ERR["receive() / keepalive()<br/>(Detects Drop / Heartbeat Fail)"] -->|"Non-blocking Signal"| CH[("reconnectCh<br/>(Buffered 1)")]
        CH --> SUP["supervisor()<br/>(Dedicated Goroutine)"]
        SUP --> CLEAN["disconnectSession() &<br/>abortPendingRequests()"]
        CLEAN --> REAUTH["connectSession()<br/>(TCP Dial + App & Account Re-Auth)"]
    end

    TCP -.->|"Async Error"| ERR
    REAUTH -.->|"Hot-Swap Transport"| CLI
```

### 核心重構與工程亮點 (Key SDK Improvements)

#### 1. 消除自我等待死鎖 (Eliminating Self-Wait Deadlock)
* **問題根因**：原生實作在 `keepalive()` 或 `transportTCP.receive()` 偵測到網路異常時，直接於自身協程內呼叫 `Client.Stop()`，進而阻塞於 `c.wg.Wait()` 等待自己執行 `defer c.wg.Done()`，導致客戶端永久假死（Deadlock）。
* **解決方案**：引入獨立常駐的 `supervisor()` 背景協程專責資源清理與退避重連；工作協程僅透過 `select` 非阻塞寫入 `reconnectCh` 後立即退出，確保 `WaitGroup` 永遠由外部監督者安全回收，並支援 `context` 零延遲優雅關機。

#### 2. 併發安全與在途請求保護 (Race-Free Concurrency & In-Flight Safety)
* **讀寫鎖與 Transport 熱替換**：為 `c.transport` 導入 `sync.RWMutex` 保護，防止斷線重連替換底層 TCP 連線與併發發送請求（`sendRequest` / `sendEvent`）時發生記憶體競態。
* **Map 競態修復與斷線即時釋放**：修正 `sendRequest()` 結束時未加鎖刪除 `requestRegistry` 的 Data Race 缺陷；在斷線清理階段執行 `abortPendingRequests()` 主動關閉所有在途請求通道，防止上游業務協程無限期阻塞。

#### 3. 會話狀態自動雙重授權 (Stateful Dual Re-Authentication)
* **協議層狀態恢復**：依據 cTrader OpenAPI Protobuf 協議規範，連線中斷後伺服器會終止所有已授權的交易帳號會話。重構後的 `connectSession()` 在每次 TCP 重連後自動依序完成 `ProtoOAApplicationAuthReq` 與 `ProtoOAAccountAuthReq` 雙重驗證，確保實盤行情訂閱與下單路由無縫復原。

---

## Part 2: Production Execution System (`ctrader-nexus` — Private Architecture)

> **Note:** To protect proprietary trading strategies and risk parameters, the `ctrader-nexus` application layer is maintained in a private repository. The architecture diagram below illustrates how this open-source SDK serves as the low-latency connectivity backbone in production.

`ctrader-nexus` 是一個單體高併發 Go 常駐型交易執行守護進程（Daemon），整合原生 `net/http` Webhook 路由、`pgx` PostgreSQL 長連線池與進程內風控排程器，直接透過本 SDK 的長連線通道執行低延遲下單與強制平倉：

```mermaid
flowchart LR
    CALLER(("Strategy Webhook")) -->|"HTTP POST"| HTTP["Ingress Gateway<br/>[cmd/main.go, handler.go]"]
    HTTP -->|"Dispatch Entry / Exit"| SVC["TradeService Core<br/>[service.go]"]

    subgraph Guards ["Pre-Trade Sizing & Risk Filters"]
        CALC["Risk Volume & OTE Entry<br/>[risk_calculator.go, ote_calculator.go]"]
        PROT["News & Session Guards<br/>[news.go, session.go]"]
    end

    subgraph Cron ["In-Process Risk Scheduler"]
        SCHED["Cron Scheduler [scheduler.go]<br/>(Syncs FF Calendar / Forces Session Exit)"]
    end

    SVC <--> Guards
    SCHED -->|"Force Flatten"| SVC
    SCHED -->|"Fetch Calendar"| FF(("Forex Factory"))

    SVC <-->|"pgx Pool"| DB[("Supabase PostgreSQL<br/>[repository.go]")]
    SVC -.->|"Alerts"| NOTIFY(("Alert Notifier<br/>[notifier.go]"))

    SVC -->|"Protobuf Commands"| SDK["Refactored cTrader SDK<br/>[ctrader.go, client.go, transport_tcp.go]<br/>(Supervisor Auto-Reconnect)"]
    SDK <-->|"Persistent TCP/TLS"| BROKER{{"cTrader OpenAPI Server"}}
```

### 實盤整合模組說明 (Production Modules Overview)
* **低延遲訊號入口與資料庫持久化 (`handler.go`, `repository.go`)**：以 Go 原生 `net/http` 接收外部策略 Webhook 訊號，透過 `pgx` 長連線池存取 PostgreSQL 每日帳戶淨值快照與事件紀錄，確保系統狀態一致性。
* **交易前風控濾網與動態倉位精算 (`service.go`, `risk_calculator.go`, `ote_calculator.go`)**：每筆委託送出前依序經過新聞禁交易窗口與交易時段檢查（`news.go`, `session.go`），並依據當日淨值基準與止損距離動態計算下單手數與最佳限價進場點位（OTE）。
* **進程內主動風控排程 (`scheduler.go`, `notifier.go`)**：定期同步 Forex Factory 財經日曆，並於高衝擊經濟數據公布前或特定盤別收盤時自動觸發強制全平倉指令，搭配異常即時告警機制。

---

## Quick Start & Concurrency Verification

### 初始化與雙重授權範例 (Initialization)

```go
package main

import (
	"log/slog"
	"os"
	"time"

	"[github.com/diegobernardes/ctrader](https://github.com/diegobernardes/ctrader)"
	"google.golang.org/protobuf/proto"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	client := &ctrader.Client{
		ApplicationClientID: os.Getenv("CTRADER_CLIENT_ID"),
		ApplicationSecret:   os.Getenv("CTRADER_CLIENT_SECRET"),
		AccountID:           os.Getenv("CTRADER_ACCOUNT_ID"),
		AccessToken:         os.Getenv("CTRADER_ACCESS_TOKEN"),
		Deadline:            10 * time.Second,
		Logger:              logger,
		Live:                false, // true for live.ctraderapi.com:5035
		HandlerEvent: func(msg proto.Message) {
			// Handle asynchronous server push events (execution, spot ticks, etc.)
		},
	}

	// Establishes TCP/TLS connection, completes App + Account Auth, and starts supervisor
	if err := client.Start(); err != nil {
		panic(err)
	}
	defer client.Stop()
}
```

### 競態條件與死鎖回歸測試 (Race & Deadlock Tests)

專案內建無需外部網路即可重現自我等待死鎖路徑的 Mock Transport 單元測試，並通過 Go 語言嚴格的 Race Detector 驗證：

```bash
go test -race -v ./...
```
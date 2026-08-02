# 面試 Demo 指南

這份指南只描述目前程式真正做到的能力。不要沿用未重新量測的固定 QPS
或覆蓋率數字；面試時可以直接執行 benchmark 和測試作為證據。

## 30 秒定位

> 這是一個我用 Go 做的 RTB 核心服務。它不是完整廣告平台，而是聚焦三個
> 後端問題：用 bounded worker pool 控制瞬間流量、用 Redis Lua 保證多實例
> 不會同時超扣預算，以及用雙向 gRPC stream 承接連續 bid request。這裡的
> 預算模型是立即扣款，不是假裝已完成 production reservation lifecycle。Demo 會
> 固定送三筆請求，展示兩筆成功、一筆被 hard cap 拒絕，最後再核對 Redis
> 餘額與服務 metrics。

## 五分鐘展示流程

### 1. 啟動服務（30 秒）

第一個終端：

```bash
make run
```

可以說：

> Compose 先等 Redis health check 通過，服務才啟動。gRPC 與 HTTP 預設只
> 綁在 `127.0.0.1`，避免把沒有驗證機制的 demo API 暴露到區網。

### 2. 跑固定情境（60 秒）

第二個終端：

```bash
make demo
```

預期會看到：

```text
RTB interview demo
Budget reset: adv-001 = 220 cents
Stream proof: sent 2 requests before reading the first response

demo-01   ACCEPTED  bid=$1.10  advertiser=adv-001
demo-02   ACCEPTED  bid=$1.10  advertiser=adv-001
demo-03   REJECTED  reason=insufficient budget

Remaining budget: 0 cents
Stats delta: processed=3 success=2 dropped=0 queue_len=0
DEMO PASS
```

可以說：

> Client 先把預算重設成 220 cents，再連續送兩筆 `$1.00` floor request，
> 第一次 `Recv` 前已經有兩筆 in-flight。兩筆 `$1.10` 回應完成扣款後才送第三
> 筆，所以第三筆會固定被 hard cap 拒絕。Client 比較執行前後的 metrics 差值；
> 展示使用專用本機 instance，確保 shared metrics 可以重播。

### 3. 解釋兩個關鍵 invariant（90 秒）

只需要打開：

- `internal/bidprocessor/processor.go`
- `internal/budgetlimiter/scripts.go`

可以說：

> 第一個 invariant 是 overload 不會無限制吃記憶體。Queue 有固定容量，
> 滿了就立即回 `queue full`。每個同步請求的 deadline 也會跟著 job 進
> queue；caller 已逾時的 job 不會稍後才去 Redis 扣款。

> 第二個 invariant 是預算不會在併發下超扣。Lua 讓檢查與扣款成為一個
> Redis 原子操作。實際減法交給 Redis 的整數指令，不用 Lua double 計算，
> 所以超過 `2^53` 的合法 `int64` 也不失真；扣款和不足時的 rollback 都會
> 保留既有 TTL。因為這個扣款腳本不是 idempotent，runtime Redis client 也
> 關閉透明自動重試，避免回覆遺失時把同一個命令重播。

### 4. 展示驗證（60 秒）

```bash
make verify
```

可以說：

> 這會跑完整測試、Go race detector 和 static analysis。回歸測試特別覆蓋
> concurrent deduction、TTL、`int64` 邊界、仍在 queue 且尚未送出
> deduction 的逾時請求不會晚扣款、shutdown admission gate、Submit/Stop
> 競態，以及真正 generated gRPC client 的端到端 round trip。

### 5. 主動說明邊界（60 秒）

> 這個 demo 在 budget authorization 時立即扣款，並把 response 的 `won`
> 欄位當成 simulated win。真實 RTB 不應在送出 bid 時就知道是否得標；
> production 版本會使用帶 idempotency receipt 的 hold，收到 auction-result
> event 後才 settle 或 release。另外還需要 TLS/auth、pacing、event
> delivery、tracing 與 Redis HA。Redis 異常時目前是 fail-closed，因為
> hard budget cap 比多投一筆 bid 更重要。

這段主動說明能避免把 demo 說成已完成的 production ad exchange。

展示結束後，在第一個終端按一次 `Ctrl+C` 停止服務，再執行
`make docker-down` 停止 Redis。

## 架構追問

### 為什麼用 worker pool，不是每筆請求直接開 goroutine？

直接開 goroutine 沒有自然上限，流量尖峰時會把壓力轉成 goroutine、記憶體
與 Redis 連線壓力。固定 worker 數與 bounded queue 讓資源上限可預測，queue
滿時則明確 load shed。

### 為什麼是雙向 gRPC stream？

Exchange 可以在同一條 HTTP/2 連線持續送 request，service 也能持續回
response，不需要每筆建立新連線。實作上允許接收與處理重疊，但同一條 stream
永遠只有一個 sender，並依 request 順序回應。這避免 concurrent `Send`，代價
是慢 request 可能造成 head-of-line blocking；我不把它宣稱成已證明的低延遲
multiplexing pipeline。

### Lua 為什麼不用 `GET`、在 Go 判斷、再 `SET`？

那會產生 read-modify-write race。兩個服務實例可能同時看到相同餘額並都允許
扣款。Lua 在 Redis 內把整段操作原子化。

### 為什麼不用 Lua 的 `tonumber` 做金額減法？

Redis Lua 使用 double 表示 number，超過 `2^53` 後不能精確表示每個整數。
目前由 Redis `DECRBY` / `INCRBY` 執行完整 `int64` 算術，Lua 只判斷結果正負，
最後以字串讀回精確餘額。

### Queue timeout 與 Redis timeout 有什麼差別？

Queue timeout 表示請求等太久，caller 已經不需要結果。Deadline 必須放在 job
裡，否則 worker 之後仍可能扣款。Redis timeout 則是 dependency failure；
目前回傳錯誤並拒絕出價。這個保證只涵蓋尚未開始扣款的 queued job；若 Redis
已執行命令但回覆遺失，結果仍是 commit-unknown。Demo 關閉自動重試，production
則必須用 request ID 與 idempotency receipt 解決人工或上游重送。

### 這是 rate limiter 還是 budget limiter？

是 budget limiter。它只做 hard-cap deduction，沒有 token refill。真正的
rate limiter 或 campaign pacing 需要時間維度與補充策略。

### 你怎麼證明吞吐量？

```bash
make bench
```

回答當次機器、Go 版本、Redis 部署方式和 benchmark 結果。不要把單機舊結果
當成跨環境 SLA，也不要把 enqueue throughput 說成完整 end-to-end QPS。

## 一分鐘 STAR 故事

> **Situation:** 初版表面上有 worker pool、Lua 和 proto 檔，但真正執行時
> gRPC 沒有註冊或 Serve，stats 不是合法 JSON，而且仍在 queue 的 timeout
> request 仍可能在背景扣款。
>
> **Task:** 我要把它從「能閱讀的架構範例」變成可重播、可驗證的面試 demo。
>
> **Action:** 我先用 runtime 和 race-oriented tests 找到斷點，再生成真正
> protobuf/gRPC stubs、序列化 stream writes、把 request context 帶進 queue，
> 並將 Lua 改成 exact integer 與 TTL-preserving deduction、關閉非冪等扣款
> 的透明重試。最後加入固定 220-cent 情境與端到端驗證。
>
> **Result:** 現在一條指令能啟動依賴，另一條能穩定重播兩成功一拒絕；核心
> invariant 有 unit、integration 和 race tests，而 production 缺口也有明確
> 說明。

## 45-second English version

> This project is a compact real-time bidding core built in Go. I focused on
> three backend concerns: bounded concurrency with load shedding, atomic budget
> deduction across service instances, and a bidirectional gRPC interface.
> The demo resets one advertiser to a 220-cent budget and streams three fixed
> requests. Two $1.10 bids are accepted, the third is rejected by the hard cap,
> and the client verifies both the remaining Redis balance and the metrics
> delta. The important correctness work is that a timed-out queued request
> cannot charge later, stream writes have a single sender, and Redis performs
> exact integer deductions without dropping TTLs. I treat auction settlement,
> pacing, authentication, and high availability as explicit production
> extensions rather than claiming they already exist.

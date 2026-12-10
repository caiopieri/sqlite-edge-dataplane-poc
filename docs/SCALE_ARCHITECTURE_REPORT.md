# Relatório Técnico de Escala: Núcleos Adaptativos (`3 Máquinas/Núcleo`) & Control Plane Híbrido PostgreSQL + SQLite (`0 → 5.000.000` Clientes)

> **Regra de evidência real:** Todos os números neste relatório foram calibrados diretamente a partir dos binários compilados em `--release` executando SQLite WAL, Group Commit, `dot_simd` AVX2+FMA, FTS5 `immutable=1+mmap`, Pingora `429` e o benchmark real de *roll-up*/spooling em SQLite WAL ([`src/stage12_cell_scale_sim.rs`](../src/stage12_cell_scale_sim.rs)).

---

## 1. Topologia da Arquitetura: Data Plane em Núcleos (`N-1 Safe`) + Control Plane PostgreSQL Fora do Hot Path

Cada **Núcleo (Cell)** é um cluster compartilhado de **3 máquinas distribuídas em 3 Zonas de Disponibilidade (AZs)** com orçamento de capacidade dimensionado para **quorum N-1 (`2 × capacidade_individual`)**: se uma máquina sofrer `kill -9` no meio de um pico `5x`, as 2 máquinas sobreviventes absorvem 100% da carga nominal sem degradar o SLA.

```mermaid
flowchart LR
    C["Clientes & Agentes (0 -> 5M Tenants)"] --> P["Borda Pingora + ArcSwap (Rate Limit 429 em RAM, 0ms Auth)"]
    P -->|"Hot Path OLTP / RAG / FTS5"| N1["Núcleo N: 3 Máquinas em 3 AZs (Primário + Hot Standby TCP + Replica)"]
    P -->|"Burst Reativo (>72% Carga)"| P2["Pool 2: Burst Hora/Contêiner (Boot 20s, Drain Limpo -> 0)"]
    P -->|"Absorção Instantânea (<20s)"| P3["Pool 3: Serverless Rust Edge ($0.35 / 1M reqs)"]
    N1 -->|"Async WAL Batch 160x (zstd + AEAD)"| S3["MinIO / Object Storage S3 Imutável + Parquet OLAP"]
    N1 -->|"Spool SQLite WAL + Roll-up 5m"| PG["PostgreSQL HA Enxuto (Control Plane + Ledger + Faturamento)"]
    PG -.->|"Snapshot Assíncrono (ArcSwap)"| P
```

### Divisão Clara de Responsabilidades (Mix Ultra-Eficiente PostgreSQL + SQLite)

| Camada / Dado | Motor Escolhido | Chamadas no Hot Path por Req | Por Quê? |
| :--- | :--- | :---: | :--- |
| **Dados dos Tenants (`OLTP`, Vetores `RAG`, Fila, Cron)** | **SQLite WAL Actor (`Group Commit 16×`)** | `1` local (NVMe + RAM) | Isolamento total por arquivo `.db`, zero contenção cross-tenant, criptografia AEAD + replicação TCP `<1 ms` (`RTO 8–25 ms`, `RPO=0`). |
| **Roteamento & Quotas de Borda (`429`)** | **Cloudflare `pingora` + `ArcSwap` + `Rate`** | **`0`** chamadas externas | Lookup lock-free em ~`25–67 ns`, `100k` domínios em ~`8.4–20 MB` RAM; derruba flood DDoS em RAM antes do Data Plane. |
| **Catálogo Global Compartilhado & OLAP** | **SQLite `immutable=1+mmap` + Parquet S3** | `0` rede (Page Cache Linux) | `0.09 MB` PSS extra por cliente (`FTS5`); `Parquet` pula `99%` dos bytes via `Range GET`. |
| **Agregação de Uso (`Metering Roll-up 5 min`)** | **RAM Node Collector + `node_metering_spool.db` (SQLite WAL)** | `0` banco remoto | Agrega `28,7M eventos/s` (`34,8 ns/ev`) em RAM; escreve lote comprimido no spool WAL local a cada 5 min para sobreviver queda do PG. |
| **Catálogo, RBAC, Chaves de API, Leases, Ledger Contábil & Faturas** | **PostgreSQL HA (`Patroni + WAL-G`)** | **`0` queries/req** | ACID multi-tabela, `CONSTRAINT` financeira, `UNIQUE(tenant_id, window_id)` anti-duplicidade em cobrança, auditoria fiscal/Stripe. |

---

## 2. Sonda Empírica ao Vivo & Eixos de Saturação de 1 Núcleo (Cenário 0)

Antes de simular qualquer curva de escala, [`run_empirical_saturation_probe`](../src/stage12_cell_scale_sim.rs) executa uma bateria mista real em `--release` (`75%` leitura `FTS5 immutable+mmap`, `20%` escrita WAL via Actor `Group Commit`, `5%` scan vetorial `dot_simd` AVX2+FMA em `2.000 × 384D`), varrendo `1 → 64` threads concorrentes para medir onde a latência `P99` dobra/triplica (*joelho de saturação*) e aplicar fator conservador de **55%** (`derating` para TLS Pingora + TCP Hot Standby + S3 async).

### Hardware 1 — DevBox Local (`Intel Xeon @ 2.30 GHz`, `2 vCPUs`, `MinIO S3 Real`)

- **Joelho Empírico Medido:** **`4` threads concorrentes** → **`11.455 QPS` (`5.727,7 QPS/vCPU`)** | **Pico Bruto:** `15.783 QPS` (`32 threads`) | **Capacidade Líquida Calibrada (55%):** **`3.150,3 req/s por vCPU`**.

| Threads | Throughput Real (`QPS`) | `QPS / vCPU` | P50 (`ms`) | P95 (`ms`) | P99 (`ms`) | Regime Observado |
|---:|---:|---:|---:|---:|---:| :--- |
| `1` | `4.195` | `2.097` | `0.061` | `0.950` | `1.047` | Subutilizado (single thread) |
| `2` | `7.557` | `3.779` | `0.086` | `0.959` | `1.540` | Escala quase linear (`1,80×`) |
| **`4`** | **`11.455`** | **`5.728`** | **`0.115`** | **`1.418`** | **`2.157`** | **Joelho Ideal (`3150.3 req/s/vCPU` @ 55%)** |
| `8` | `14.326` | `7.163` | `0.124` | `2.523` | `4.331` | P99 sobe `> 4×` (fila no Actor/CPU) |
| `16` | `15.632` | `7.816` | `0.158` | `4.639` | `7.559` | Saturação de contenção CPU |
| `32` | `15.783` | `7.892` | `0.180` | `8.575` | `14.079` | Platô máximo (`P99 13×`) |
| `64` | `15.478` | `7.739` | `0.204` | `16.959` | `25.855` | Queda de vazão + explosão de tail |

### Hardware 2 — GitHub Actions CI (`AMD EPYC 7763`, `4 vCPUs`, `16 GB RAM`, [Run #48463286444](https://github.com/caiopieri/sqlite-edge-dataplane-poc/actions/runs/48463286444))

- **Joelho Empírico Medido:** **`16` threads concorrentes** → **`28.694 QPS` (`7.173,5 QPS/vCPU`)** | **Pico Bruto:** `29.043 QPS` (`32 threads`) | **Capacidade Líquida Calibrada (55%):** **`3.945,4 req/s por vCPU`** (`+25,2%` eficiência por vCPU vs DevBox).

| Threads | Throughput Real (`QPS`) | `QPS / vCPU` | P50 (`ms`) | P95 (`ms`) | P99 (`ms`) | Regime Observado |
|---:|---:|---:|---:|---:|---:| :--- |
| `1` | `6.506` | `1.627` | `0.036` | `0.633` | `0.647` | Subutilizado (single thread) |
| `2` | `11.290` | `2.822` | `0.048` | `0.659` | `1.192` | Escala limpa (`1,74×`) |
| `4` | `20.253` | `5.063` | `0.038` | `0.729` | `1.270` | 4 vCPUs ativos (`3,11×`) |
| `8` | `25.756` | `6.439` | `0.178` | `0.930` | `1.460` | Escalando para platô |
| **`16`** | **`28.694`** | **`7.173`** | **`0.479`** | **`1.377`** | **`1.902`** | **Joelho Ideal (`3945.4 req/s/vCPU` @ 55%)** |
| `32` | `29.043` | `7.261` | `1.033` | `2.333` | `3.073` | Platô máximo (`P99 4,75×`) |
| `64` | `28.017` | `7.004` | `2.147` | `4.695` | `6.363` | Queda de vazão + aumento de tail |

- **Comparação Rápida DevBox vs. CI EPYC nos Cenários 1–10:**
  - **Caos 24h (Cenário 5, pico `572.788 RPS`, `5.927B reqs/dia`):** `$50.21/dia` híbrido vs `$66.40/dia` estático (**`-24,39%`**), `-99,76%` vs Serverless (`$20.747,76`), Pool 2 drenado a **`0`** workers.
  - **Saturação Núcleo 1 (Cenário 3):** satura em **`280.398 RPS`** (`453.206` tenants, `T5-MaxCell`) → **Núcleo 2 nasce menor em `T4-Large`**.
  - **Escala 5M (Cenário 8):** `10x T3-Medium` (`30` máq.) por **`$7.028,28/mês`** (**`$1.41/1k clientes`**, `$0.0068/1M reqs`, `-93,07%` vs AWS RDS, `-99,81%` vs Serverless).
  - **Roll-up PostgreSQL + SQLite (Cenário 10):** **`40,40M eventos/s`** (`24,75 ns/ev`), flush SQLite WAL **`9,86 ms`**, **`$78,00/mês` PG HA (`1,10%` da fatura 5M)**, `0` `5xx` em queda de 30 min e `0` cobranças duplicadas.

---

## 3. Escada Adaptativa de Tiers por Núcleo (`T0-Nano → T5-MaxCell`)

Em vez de nascer caro ou escalar cedo demais para máquinas gigantes, cada Núcleo sobe progressivamente nos **5 eixos simultâneos** (CPU `RPS`, RAM `working set`, fila `WAL PUT`, `70%` disco NVMe, e cap de *Blast-Radius* de **`500.000` tenants/núcleo**):

| Tier | Spec / Nó (`3×/Núcleo`) | Budget N-1 (`2×`) | Teto Seguro `N-1` (`RPS`) | Trigger Split `72%` (`RPS`) | Emergência `85%` (`RPS`) | Máx. Tenants | Eixo Limitante | Compute / Mês | `$/1M Reqs Cap` |
| :--- | :--- | :--- |---:|---:|---:|---:| :--- |---:|---:|
| **`T0-Nano`** | `2 vCPU / 4 GB / 40 GB` | `4 vCPU / 8 GB` | `12.601` | `9.073` | `10.711` | `59.393` | RAM Working Set | **`$16.50`** | `$0.00070` |
| **`T1-Micro`** | `4 vCPU / 8 GB / 80 GB` | `8 vCPU / 16 GB` | `25.202` | `18.145` | `21.422` | `124.772` | RAM Working Set | **`$31.50`** | `$0.00067` |
| **`T2-Small`** | `8 vCPU / 16 GB / 160 GB` | `16 vCPU / 32 GB` | `50.404` | `36.291` | `42.843` | `255.530` | RAM Working Set | **`$60.00`** | `$0.00064` |
| **`T3-Medium`** | `16 vCPU / 32 GB / 320 GB` | `32 vCPU / 64 GB` | `100.808` | `72.582` | `85.687` | `500.000` | Blast-Radius Cap + CPU | **`$117.00`** | `$0.00062` |
| **`T4-Large`** | `32 vCPU / 64 GB / 640 GB` | `64 vCPU / 128 GB` | `201.616` | `145.164` | `171.374` | `500.000` | Blast-Radius Cap + CPU | **`$234.00`** | `$0.00062` |
| **`T5-MaxCell`** | `64 vCPU / 256 GB / 3.84 TB` | `128 vCPU / 512 GB` | `403.232` | `290.327` | `342.747` | `500.000` | Blast-Radius Cap + CPU | **`$495.00`** | `$0.00066` |

---

## 4. Ciclo Completo de Vida & Saturação (Cenários 1 a 4 — DevBox)

```mermaid
flowchart LR
    S1["Day 0: 1x T0-Nano ($17.48/mês)"] -->|"Dia 148 & 176 (Upgrade Rolling)"| S2["Tração 180d: T2-Small (-34.7% vs Estático)"]
    S2 -->|"Crescimento Exponencial"| S3["Núcleo 1 T5-MaxCell Satura (453k tenants / 223.9k RPS)"]
    S3 -->|"Nasce Menor (< T5) + ArcSwap Zero-Downtime"| S4["Núcleo 2 em T3-Medium -> T4-Large -> Scale-Down p/ T3-Medium"]
```

1. **Cenário 1 — Day 0 / Bootstrap (`0 → 1.000` clientes, `5 → 150 RPS`):** `1` Núcleo **`T0-Nano`** (`3` máquinas) = **`$16.50/mês` compute + `$0.98/mês` S3/PUTs = `$17.48/mês` total** (`0` erros `5xx`), **94,2% mais barato** que AWS RDS Multi-AZ (`$302.40/mês`) e **97,0% mais barato** que DB Serverless Puro (`$590.33/mês`).
2. **Cenário 2 — Crescimento Vertical Adaptativo (`180` dias, `1k → 120k` clientes, `150 → 18k RPS`):** Rolling upgrade em 2 degraus (`Dia 148: T0-Nano → T1-Micro` @ `51.233` tenants · `Dia 176: T1-Micro → T2-Small` @ `107.889` tenants) = **`$451.75`** em 180d vs `$691.50` estático (**`34,67%` economia**, **`0` `5xx`**).
3. **Cenário 3 — Saturação Exponencial do Núcleo 1 (`100k → 750k` clientes):** Núcleo 1 atinge limite de segurança aos **`453.206` tenants (`223.887 RPS`)** em `T5-MaxCell` (por `Blast-Radius Cap 500k`) e nasce o **Núcleo 2 pequeno em `T4-Large`** (jamais `T5-MaxCell` ocioso, `0` `5xx`).
4. **Cenário 4 — Rebalanceamento Live + Crescimento + Scale-Down com Histerese (`180` min):**
   - **Minuto `21`:** Núcleo 1 atinge `73,8%` → Núcleo 2 nasce em **`T3-Medium`**, migra **`99.240` tenants live** (`0,0 ms` downtime via Etapa 7 Hot Standby + Etapa 10 `ArcSwap`, `RPO = 0`), derrubando Núcleo 1 de `73,8% → 56,1%`.
   - **Minutos `30–119`:** Núcleo 2 escala verticalmente para **`T4-Large`**; pico súbito entre `100–112` vai para Pool 2/3 sem forçar upgrade desnecessário para `T5`.
   - **Minuto `153` (queda sazonal):** após 20 minutos consecutivos `<52%` (*anti-flapping hysteresis*), Núcleo 2 desce de volta para **`T3-Medium`** com **`0` `5xx`**.

---

## 5. Descoberta FinOps Crítica + Caos 24h com 8 Picos Aleatórios, Anti-DDoS & AZ `kill -9` (Cenários 5–7)

### Trade-Off FinOps Medido na Calibração Inicial vs. Arquitetura Otimizada

Durante a primeira execução empírica na DevBox, a simulação revelou uma **armadilha real de engenharia**: se o Pool 2 demorar **`120s`** (VM tradicional com boot frio), o Pool 3 Serverless custar **`$1.80/1M`** e cada escrita gerar `PUT` com batching de apenas `16×`, um pico de `123k RPS` despeja `~31M` reqs em serverless caro durante a janela de boot, fazendo o modelo híbrido custar **`$131.27/dia` vs `$80.07/dia` estático (`-63,9%` pior!)**.

Ao aplicar 3 otimizações nativas do nosso Data Plane:
1. **Batching assíncrono `160×` no S3** (`16×` Group Commit `2ms` da Etapa 1 **×** `10×` empacotamento WAL porque o Hot Standby TCP da Etapa 7 já garante `RPO = 0` intra-célula),
2. **Workers pré-aquecidos no Pool 2 com boot em `20s`** (contêiner/Firecracker snapshot, **`$0.032/h`**, `23.056 RPS/worker` calibrados na sonda empírica),
3. **Pool 3 Edge Stateless Rust a `$0.35/1M reqs`** (padrão Cloudflare Workers / AWS Lambda Rust),

a economia inverte completamente a favor do Scheduler Híbrido:

| Cenário de Sobrevivência (DevBox Calibrado) | Métricas Reais Medidas | Resultado FinOps / SLA |
| :--- | :--- | :--- |
| **Cenário 5 — Caos 24h (8 picos aleatórios `3,2×–7,87×`, resolução `10s`)** | `350k` tenants (`21.949 → 60.969 RPS` base diurno; pico **`457.349 RPS`**; `4.732.818.254` reqs/dia): Pool 1 **`82,03%`**, Pool 2 **`17,38%`** (`18` workers pico → **`0` após *drain***), Pool 3 **`0,59%`** | **`$41.01/dia`** vs Estático-para-Pico `$59.68/dia` (**`-31,29%` economia**) vs Serverless `$16.566,63` (**`-99,75%`**) vs AWS RDS `$1.496,71` (**`-97,26%`**) · **`0` `5xx`** |
| **Cenário 6 — Noisy Neighbor / DDoS `80.000 RPS` + Pico Orgânico `32.000 RPS`** | `3` tenants abusivos em 10 min: `Pingora` bloqueou **`47.730.000` reqs `HTTP 429` (`99,44%`)** em RAM; legítimos `19.200.000` OK (`0` `5xx`) | Evitou **`$228.39` de *bill shock*** em apenas 10 min (`$6.81` mitigado vs `$235.20` sem rate limit) |
| **Cenário 7 — Queda Catastrófica (`kill -9` 1/3 máq.) durante Pico `5×` (`463.717 RPS`)** | Quorum `2/3` segurou **`403.232 RPS`** no Pool 1 `N-1` + `60.485 RPS` nos Pools 2/3 | **Hot Standby RTO `8,15 ms`**, **`RPO = 0`** (`0` chaves perdidas), **`0` `5xx`**, novo nó hidratado do S3 em `4,5s` |

---

## 6. Curva Exponencial de Custo & Núcleos (`100 → 5.000.000` Clientes — Cenários 8 e 9)

| Clientes | RPS Base / Pico | Núcleos (Máquinas) | Mix Adaptativo | Compute + Burst + S3/mês | `$/1k Clientes` | `$/1M Reqs` | Ociosidade | vs AWS RDS | vs Serverless |
|---:|---:|---:|---|---:|---:|---:|---:|---:|---:|
| **`100`** | `8 / 26` | `1` (`3`) | `1x T0-Nano` | **`$16.65`** | `$166.47` | `$0.803` | `99.9%` | **`-94.1%`** | **`-77.2%`** |
| **`1.000`** | `80 / 256` | `1` (`3`) | `1x T0-Nano` | **`$17.70`** | `$17.70` | `$0.085` | `99.4%` | **`-93.7%`** | **`-97.6%`** |
| **`10.000`** | `800 / 2.560` | `1` (`3`) | `1x T0-Nano` | **`$28.25`** | `$2.82` | `$0.014` | `93.7%` | **`-90.1%`** | **`-99.6%`** |
| **`100.000`** | `8.000 / 25.600` | `1` (`3`) | `1x T1-Micro` | **`$148.70`** | `$1.49` | `$0.007` | `68.3%` | **`-94.4%`** | **`-99.8%`** |
| **`500.000`** | `40.000 / 128.000` | `1` (`3`) | `1x T3-Medium` | **`$797.83`** | `$1.60` | `$0.008` | `60.3%` | **`-93.7%`** | **`-99.8%`** |
| **`1.000.000`** | `80.000 / 256.000` | `2` (`6`) | `2x T3-Medium` | **`$1.593.77`** | `$1.59` | `$0.008` | `60.3%` | **`-93.7%`** | **`-99.8%`** |
| **`2.500.000`** | `200.000 / 640.000` | `5` (`15`) | `5x T3-Medium` | **`$3.985.31`** | `$1.59` | `$0.008` | `60.3%` | **`-93.7%`** | **`-99.8%`** |
| **`5.000.000`** | `400.000 / 1.280.000` | `10` (`30`) | `10x T3-Medium` | **`$7.968.74`** | **`$1.59`** | **`$0.008`** | **`60.3%`** | **`-93.7%`** | **`-99.8%`** |

### Cenário 9 — Mix Unificado de 1.000.000 Clientes (`52k OLTP + 8k RAG + 6,4k Fila + 13,6k FTS5 Imutável + 600 scans/min Parquet`)
- **Fatura mensal otimizada:** **`$1.593,77/mês`** vs `$256.969,52/mês` tradicional sem otimizações (**`-99,38%` = `$255.375,75/mês` economizados**).
- **Economias por técnica:** Batching `160×` corta S3 PUTs de `57.024M` → **`356,4M/mês`** (`-$255.004,20/mês`), `zstd` no WAL economiza `-$32,25/mês`, Page Cache compartilhado (`immutable=1+mmap`) evita **`6,25 TB`** de RAM duplicada, e `ProjectionMask` no Parquet S3 poupa **`624,3 TB/mês`** de scan de rede.

---

## 7. Cenário 10 — Veredicto PostgreSQL + SQLite: Arquitetura Híbrida Zero-Hot-Path para Control Plane & Billing

**Pergunta:** *Vale a pena colocar PostgreSQL no Control Plane para billing/ledger/catálogo, e qual é a forma ultra-eficiente de misturar PostgreSQL com o nosso Data Plane SQLite?*

**Resposta Curta & Comprovada:** **SIM — vale muito a pena a partir de ~1.000 clientes, desde que o PostgreSQL seja 100% banido do hot path (`0` queries PG por requisição do usuário final).** Usar SQLite para ledger financeiro global distribuído multi-org criaria dor desnecessária de *joins*, auditoria fiscal, *double-entry* e webhooks de cobrança; já colocar PostgreSQL no hot path de autenticação ou telemetria evento-a-evento custaria **`$279.129,60/mês` em 5M clientes** e viraria o gargalo único do sistema.

### Topologia Zero-Hot-Path + Spool Resiliente

```mermaid
flowchart LR
    U["Req de Cliente"] --> E["Pingora Edge (ArcSwap RAM, 0ms)"]
    E --> D["SQLite Cell Actor (Data Plane)"]
    D -->|"Memória RAM Local (34.8 ns/evento)"| AGG["Agregator Roll-up 5m (500k -> 10k linhas)"]
    AGG -->|"Flush Transacional (15.88 ms)"| SPOOL["node_metering_spool.db (SQLite WAL NVMe Local)"]
    SPOOL -->|"COPY Batch Assíncrono (ON CONFLICT DO NOTHING)"| PG["PostgreSQL HA Enxuto (Patroni + WAL-G: Catalogo + Ledger + Faturas)"]
    PG -.->|"Sync Leases 1x/5s p/ ArcSwap (Offline-Safe)"| E
```

### Blueprint Mínimo do Schema no PostgreSQL

```sql
CREATE TABLE organizations (id BIGINT PRIMARY KEY, name TEXT NOT NULL, billing_plan TEXT NOT NULL, stripe_customer_id TEXT);
CREATE TABLE api_keys (key_hash BYTEA PRIMARY KEY, org_id BIGINT REFERENCES organizations(id), tenant_id BIGINT, scopes TEXT[], revoked_at TIMESTAMPTZ);
CREATE TABLE tenant_directory (tenant_id BIGINT PRIMARY KEY, org_id BIGINT NOT NULL, cell_id INT NOT NULL, domain TEXT UNIQUE, generation_id BIGINT NOT NULL);
CREATE TABLE cell_leases (cell_id INT NOT NULL, node_id INT NOT NULL, generation_id BIGINT NOT NULL, expires_at TIMESTAMPTZ NOT NULL, PRIMARY KEY (cell_id, node_id));
CREATE TABLE usage_rollups_5m (
    id BIGSERIAL PRIMARY KEY, window_id BIGINT NOT NULL, tenant_id BIGINT NOT NULL,
    req_count BIGINT NOT NULL, cpu_usec BIGINT NOT NULL, db_writes BIGINT NOT NULL, egress_bytes BIGINT NOT NULL,
    UNIQUE (tenant_id, window_id) -- garante cobrança exact-once mesmo com reenvio após falha de rede/ACK
);
CREATE TABLE billing_ledger_entries (id BIGSERIAL PRIMARY KEY, org_id BIGINT NOT NULL, idempotency_key TEXT UNIQUE NOT NULL, amount_cents BIGINT NOT NULL, kind TEXT NOT NULL, created_at TIMESTAMPTZ DEFAULT now());
CREATE TABLE invoices (id BIGSERIAL PRIMARY KEY, org_id BIGINT NOT NULL, period_month TEXT NOT NULL, total_cents BIGINT NOT NULL, status TEXT NOT NULL);
```

### Benchmark Real Medido & Simulação de Queda de 30 Minutos do PostgreSQL (`RollupOutageDrill`)

| Métrica Medida em Rust (`--release`) | DevBox (`2 vCPU` Xeon) | GitHub CI (`4 vCPU` AMD EPYC) | O que Comprova na Prática |
| :--- | :---: | :---: | :--- |
| **Agregação em RAM (`500.000` eventos → `10.000` tenants)** | **`28,73M ev/s`** (`34,8 ns/ev`) | **`40,40M ev/s`** (`24,75 ns/ev`) | Telemetria de billing consome `<0,5%` de CPU no nó do Data Plane (`50,0×` compressão na janela única). |
| **Flush transacional p/ Spool SQLite WAL (`10.000` linhas)** | **`15,88 ms`** | **`9,86 ms`** | Persistência local segura em `node_metering_spool.db` sem tocar no PostgreSQL. |
| **Queda Simulada de 30 min do Postgres (`6` janelas)** | **`0` erros `5xx` · `RPO = 0`** | **`0` erros `5xx` · `RPO = 0`** | Pingora continua roteando pelo `ArcSwap` em RAM; Data Plane nunca para se o PG cair. |
| **Double-Replay Idempotente (`20.000` linhas enviadas 2×)** | **`0` cobranças duplicadas** | **`0` cobranças duplicadas** | A chave única `(tenant_id, window_id)` impede bit-a-bit cobrança em dobro no retorno do PG (`INSERT OR IGNORE`). |

### Matriz de Custo & Redução de Escrita (`PostgreSQL HA + SQLite Data Plane`, `100 → 5.000.000` Clientes)

| Clientes | RPS Data Plane | PG Naive Hot-Path (`TPS` / `$/mês`) | PG Híbrido (`TPS`) | Redução Escrita | Tier PG HA Recomendado | Self-Hosted HA (`Patroni+WAL-G`) | Managed HA (`RDS/Neon`) | `% da Fatura (DevBox / CI)` | Economia vs Naive PG |
|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|
| `100` | `8` | `16` (`$282.03`) | `2.6` | **`6x`** | `2x 2vCPU/4GB HA` | **`$11.00/mês`** *(ou SQLite até 1k)* | `$19.00` | `39.79% / 39.79%` | **`-96.10%`** |
| `1.000` | `80` | `160` (`$282.34`) | `2.6` | **`62x`** | `2x 2vCPU/4GB HA` | **`$11.00/mês`** | `$19.00` | `38.33% / 38.33%` | **`-96.10%`** |
| `10.000` | `800` | `1.600` (`$562.85`) | `2.6` | **`613x`** | `2x 2vCPU/4GB HA` | **`$11.00/mês`** | `$19.00` | `28.03% / 28.03%` | **`-98.05%`** |
| `100.000` | `8.000` | `16.000` (`$5.587.10`) | `8.7` | **`1.843x`** | `2x 2vCPU/4GB HA` | **`$11.00/mês`** | `$45.00` | `6.89% / 6.89%` | **`-99.80%`** |
| `500.000` | `40.000` | `80.000` (`$27.917.10`) | `41.0` | **`1.951x`** | `2x 4vCPU/16GB HA` | **`$21.00/mês`** | `$140.00` | `2.56% / 2.90%` | **`-99.92%`** |
| **`1.000.000`** | `80.000` | `160.000` (`$55.829.60`) | `82.0` | **`1.951x`** | `2x 4vCPU/16GB HA` | **`$21.00/mês`** | `$140.00` | **`1.30% / 1.47%`** | **`-99.96%`** |
| **`2.500.000`** | `200.000` | `400.000` (`$139.567.10`) | `205.0` | **`1.951x`** | `2x 8vCPU/32GB HA` | **`$40.00/mês`** | `$240.00` | **`0.99% / 1.13%`** | **`-99.97%`** |
| **`5.000.000`** | `400.000` | `800.000` (`$279.129.60`) | `410.0` | **`1.951x`** | `2x 8vCPU/32GB HA + 1 RO` | **`$78.00/mês`** | `$360.00` | **`0.97% / 1.10%`** | **`-99.97%`** |

> **Conclusão de Engenharia:** Em **5.000.000 de clientes (`400k RPS`)**, o cluster PostgreSQL HA inteiro de Billing + Catálogo + Ledger custa **`$78,00/mês`** (`0,97%` da conta DevBox de `$8.046,74/mês` e `1,10%` da conta CI AMD EPYC de `$7.106,28/mês`), reduz em **`1.951x`** as transações no banco central, e nunca derruba uma única requisição do Data Plane caso precise reiniciar ou passe por manutenção.

# Mono FinOps Analytics — Motor de Dimensionamento de Slots e Viabilidade Financeira no Google BigQuery

Pipeline analítico *server-side* desenvolvido em Python e SQL para o ambiente **BigQuery Studio / Colab Enterprise**, projetado para avaliar a viabilidade financeira e arquitetural da transição entre os modelos de precificação **On-Demand** e **BigQuery Editions (Enterprise)**, incluindo dimensionamento de capacidade por janelas operacionais, níveis de SLA e simulação de sinergia em *pools* compartilhados.

---

## Visão Geral e Arquitetura

O projeto aplica os princípios da *FinOps Foundation* à própria execução do *pipeline*, transferindo o processamento matemático pesado para o motor distribuído (*Dremel*) do BigQuery e evitando transferência desnecessária de dados brutos ou custos de armazenamento persistente intermediário.

```text
┌──────────────────────────────────────────────────────────────────────────────┐
│                 PROJETOS MONITORADOS (region-us / 90 dias)                   │
│  [mono-finops-adhoc]  [mono-finops-etl]  [mono-finops-enterprise]  [finops]  │
└──────────────────────────────────────┬───────────────────────────────────────┘
                                       │ Sondagem Dry-Run Paralela (IAM Check)
                                       ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│         BIGQUERY SERVER-SIDE ENGINE (Projeto Executor: mono-finops-bq)       │
│                                                                              │
│  1. Materialização em Sessão: CREATE TEMP TABLE _SESSION.tcc_jobs_staging    │
│     • Extrai apenas metadados (ignora texto SQL por privacidade e RAM)       │
│  2. Algoritmo Sweep-Line (Window Functions):                                 │
│     • Reconstrói curva de concorrência segundo a segundo (start vs. end)     │
│  3. Três Camadas Analíticas:                                                 │
│     • [Passo 1] Viabilidade Financeira (On-Demand vs. Editions USD/BRL)      │
│     • [Passo 2] Dimensionamento Individual (3 Janelas × 4 SLAs)              │
│     • [Passo 3] Simulação de Sinergia em Pool Único Compartilhado            │
└──────────────────────────────────────┬───────────────────────────────────────┘
                                       │
                    ┌──────────────────┴──────────────────┐
                    ▼                                     ▼
┌───────────────────────────────────────┐ ┌────────────────────────────────────┐
│        PERSISTÊNCIA ANALÍTICA         │ │        EXPORTAÇÃO EXECUTIVA        │
│ Dataset: tb_finops_resultados         │ │ Diretório: ./output_tcc_finops/    │
│ • 1_financeiro_ondemand_vs_editions   │ │ • tcc_finops_analise_bigquery.xlsx │
│ • 2_dimensionamento_slots_individual  │ │ • Arquivos .csv individuais        │
│ • 3_simulacao_pool_compartilhado      │ │                                    │
│ (Pronto para Looker Studio)           │ │                                    │
└───────────────────────────────────────┘ └────────────────────────────────────┘
```

### Principais Características Técnicas

* **Zero Leitura de Payload SQL:** A extração na visão `INFORMATION_SCHEMA.JOBS_BY_PROJECT` ignora completamente a coluna `query`, lendo apenas `job_id`, `start_time`, `end_time`, `total_bytes_billed` e `total_slot_ms` para garantir privacidade e baixo consumo de memória.
* **Materialização Efêmera (`_SESSION`):** Consolida os metadados de múltiplos projetos via `UNION ALL` em uma tabela temporária de sessão no BigQuery (`_SESSION.tcc_jobs_staging`), eliminando custos de *storage* persistente e evitando varreduras repetidas no catálogo do sistema.
* **Sondagem *Dry-Run* Concorrente:** Valida permissões de leitura nos projetos-alvo em paralelo (`ThreadPoolExecutor`) antes da execução, isolando projetos inacessíveis sem interromper o fluxo.
* **Algoritmo *Sweep-Line* de Concorrência:** Em vez de gerar séries temporais densas segundo a segundo, modela eventos de borda (`+req_slots` no `start_time` e `-req_slots` no `end_time`) e reconstrói a curva exata de concorrência via `SUM() OVER` e `LEAD()`.
* **Aderência às Regras de Cobrança do GCP:** Aplica o arredondamento em degraus (incrementos) de **50 slots** (`CEIL(slots / 50.0) * 50`) exigido pelo *BigQuery Editions Autoscaling*.

---

## Estrutura do Código (`mono_finops_analytics.py`)

O script é organizado em 7 blocos sequenciais projetados para execução em células de notebook (BigQuery Studio / Colab Enterprise):

| Bloco / Célula | Responsabilidade Técnica | Principais Componentes |
| :--- | :--- | :--- |
| **1. Parâmetros e Catálogo** | Configuração de tarifas, câmbio, autenticação nativa (`google.auth.default()`) e classificação de perfis de carga. | `BILLING_PROJECT_ID`, `PricingConfig`, `classify_workload_profile()` |
| **2. Motor Analítico Server-Side** | Geração dinâmica das queries SQL para extração, curva de concorrência, percentis ponderados e cálculo financeiro por SLA. | `build_step1_financial_comparison_sql()`, `build_step2_project_slots_sla_sql()`, `build_step3_group_slots_sla_sql()`, `compute_sla_financials_df()` |
| **3. Dry-Run e `_SESSION`** | Validação paralela de IAM e criação da tabela temporária de sessão no BigQuery. | `_probe_project()`, `CREATE TEMP TABLE _SESSION.tcc_jobs_staging` |
| **4. Passo 1 — Financeiro** | Comparação direta de custos em USD e BRL e recomendação automatizada de modelo por projeto. | `df_step1`, simulação de *Baseline* ótimo (50 a 5.000 slots) vs. *Burst* |
| **5. Passo 2 — Slots & SLA** | Dimensionamento individual por janela operacional e cálculo dinâmico de custo/economia por nível de serviço. | `df_step2_full` (3 janelas temporais × 4 níveis de SLA) |
| **6. Passo 3 — Pool Compartilhado** | Agrupamento de projetos em reserva unificada para mensurar a redução de picos não simultâneos. | `df_step3_pool`, `classify_project_temporal_profile()`, cálculo de `sinergia_slots` |
| **7. Persistência e Exportação** | Gravação das tabelas analíticas no BigQuery e exportação local em Excel e CSV. | Dataset `tb_finops_resultados`, `tcc_finops_analise_bigquery.xlsx` |

---

## Metodologia de Cálculo

### 1. Estimativa de Slots Concorrentes por Job
Para cada consulta concluída (`job_type = 'QUERY'` e `state = 'DONE'`), a demanda média de slots simultâneos durante sua janela de execução é calculada aplicando um piso de 1.000 ms para evitar distorções em consultas sub-segundo:

$$\text{req\_slots} = \frac{\text{total\_slot\_ms}}{\max(\text{TIMESTAMP\_DIFF}(\text{end\_time}, \text{start\_time}, \text{MILLISECOND}), 1000)}$$

### 2. Parâmetros Tarifários de Referência (`region-us`)
Os cálculos financeiros utilizam as tarifas oficiais do Google Cloud para a multirregião `us` e fator de conversão cambial configurável:

| Modelo de Precificação | Unidade de Cobrança | Tarifa Base (USD) | Tarifa Convertida (BRL @ `6.1018`) |
| :--- | :--- | :--- | :--- |
| **On-Demand** | TiB faturado (`POW(1024, 4)` bytes) | US$ 6,25 / TiB | R$ 38,14 / TiB |
| **Enterprise Autoscaling** | Slot-hora ativo (degraus de 50 slots) | US$ 0,060 / slot-h | R$ 0,3661 / slot-h |
| **Enterprise Commit 1 Ano** | Slot-hora reservado (20% desconto) | US$ 0,048 / slot-h | R$ 0,2929 / slot-h |
| **Enterprise Commit 3 Anos** | Slot-hora reservado (40% desconto) | US$ 0,036 / slot-h | R$ 0,2197 / slot-h |

### 3. Modelagem Híbrida (*Baseline + Burst*)
No **Passo 1**, o motor avalia 16 candidatos de reserva fixa (`50` a `5.000` slots). Para cada intervalo ativo, a carga coberta pelo *Baseline* recebe o desconto de compromisso (1 ou 3 anos), enquanto o excedente (`burst_slot_hours`) é tarifado sob *Autoscaling* (`US$ 0,06/slot-h`), selecionando o patamar que aproxima a cobertura base de **80%** do consumo total.

### 4. Janelas Temporais e Quantis Ponderados (SLAs)
Nos **Passos 2 e 3**, os timestamps são convertidos para `America/Sao_Paulo` e segmentados em três janelas:
* **Horário Comercial (`weekday_peak`):** Segunda a sexta-feira, das 08h00 às 18h59.
* **Fora do Horário Comercial (`weekday_offpeak`):** Segunda a sexta-feira, das 19h00 às 07h59.
* **Fim de Semana (`weekend`):** Sábado e domingo (período integral).

Para cada janela, calculam-se os quantis ponderados pelo tempo de duração (`duration_sec`) nos níveis **SLA 100%** (pico absoluto), **SLA 99%**, **SLA 95%** e **SLA 80%**, arredondados para o múltiplo superior de 50 slots.

---

## Pré-requisitos e Configuração

### 1. Permissões IAM no Google Cloud
A conta ou *Service Account* executora deve possuir:
* **Nos projetos monitorados (`TCC_PROJECTS_LIST`):** Papel `roles/bigquery.resourceViewer` (*BigQuery Resource Viewer*) para leitura de `INFORMATION_SCHEMA.JOBS_BY_PROJECT`.
* **No projeto executor (`BILLING_PROJECT_ID`):** Papéis `roles/bigquery.jobUser` (execução de queries e sessões) e `roles/bigquery.dataEditor` (criação do dataset de saída, caso `OUTPUT_BQ_DATASET` seja utilizado).

### 2. Dependências Python
O ambiente gerenciado do **BigQuery Studio / Colab Enterprise** já contempla os pacotes nativos. Para execução local, instale:

```bash
pip install google-cloud-bigquery google-auth pandas numpy openpyxl db-dtypes pyarrow
```

### 3. Variáveis de Configuração (Bloco 1)
Ajuste os parâmetros no topo do script conforme o ambiente alvo:

```python
BILLING_PROJECT_ID = "mono-finops-bq"         # Projeto centralizador de faturamento/execução
BQ_REGION = "region-us"                       # Região do INFORMATION_SCHEMA
DAYS_INTERVAL = 90                            # Janela histórica em dias
TIMEZONE = "America/Sao_Paulo"                # Fuso horário para janelas comerciais
OUTPUT_BQ_DATASET = "tb_finops_resultados"    # Dataset de destino ("" para desativar gravação)
```

---

## Como Executar

1. **No BigQuery Studio (Recomendado):**
   * Abra o console do GCP no projeto `mono-finops-bq` e navegue até **BigQuery > Studio**.
   * Importe ou cole o conteúdo de `mono_finops_analytics.py` em um novo **Python Notebook**.
   * Conecte-se a um *Runtime* padrão e execute as células sequencialmente (`Shift + Enter`).
2. **Via Terminal / Ambiente Local:**
   * Autentique-se via gcloud CLI:
     ```bash
     gcloud auth application-default login
     ```
   * Execute o script (removendo ou substituindo chamadas `display()` caso rode fora de um ambiente IPython/Jupyter):
     ```bash
     python mono_finops_analytics.py
     ```

---

## Artefatos Gerados

Ao final da execução (Bloco 7), o pipeline produz:

1. **Tabelas Analíticas no BigQuery (`mono-finops-bq.tb_finops_resultados`):**
   * `1_financeiro_ondemand_vs_editions`: Consolidado de queries, TiB faturados, slot-horas, custos comparativos (USD/BRL), economia máxima e flag `recomendacao_modelo` (`MIGRAR_SLOTS` vs. `MANTER_ONDEMAND`).
   * `2_dimensionamento_slots_individual`: Matriz completa de capacidade exata e arredondada (múltiplos de 50) por janela e SLA, além de custos ajustados (`custo_autoscale_sla*_usd`, `custo_base1yr_sla*_usd`).
   * `3_simulacao_pool_compartilhado`: Métricas do pool consolidado, comparando `soma_reservas_isoladas_sla95` contra `reserva_compartilhada_sla95` e quantificando o `ganho_sinergia_sla95_slots`.
2. **Arquivos Locais (`./output_tcc_finops/`):**
   * `tcc_finops_analise_bigquery.xlsx` (pasta de trabalho com 3 abas).
   * `1_financeiro_ondemand_vs_editions.csv`, `2_dimensionamento_slots_individual.csv` e `3_simulacao_pool_compartilhado.csv`.
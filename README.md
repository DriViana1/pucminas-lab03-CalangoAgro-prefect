# Lab-05 — Orquestração de Workflows
**Instituição:** PUC Minas - 2026  
**Aluna:** Adriana Maria Santos Viana (código de aluno: 1513674)

# Tema: Calango Agro — Pipeline de Monitoramento Climático (Prefect)

Pipeline orquestrado no Prefect que coleta dados climáticos de duas fontes
independentes para cada município da carteira de apólices, confere uma fonte
com a outra e calcula indenizações e alertas do seguro paramétrico da
Calango Agro.

O projeto tem dois pipelines independentes:

- **Coleta** (`coleta_dados`): captura o clima de cada município em paralelo,
  tolera falhas pontuais e grava o resultado do dia.
- **Indenização** (`indenizacao`): disparada por uma Automation quando a coleta
  termina com sucesso, calcula indenizações, alertas e a lista de conferência
  manual.

Os dois não se chamam diretamente: entre eles trafega apenas a **data de
referência**. Os dados ficam num storage compartilhado (MinIO/S3), acessível a
qualquer worker.

---

## Arquitetura

```
prefect-scheduler/            # infraestrutura (server)
  docker-compose.yaml         # Postgres + Prefect Server + init do work pool + MinIO
  .env                        # credenciais (NÃO versionado)
  .env-example                # modelo das variáveis

prefect-worker/               # execução (workers + flows)
  docker-compose.yaml         # worker + worker-init (registra os deployments)
  Dockerfile.worker           # imagem com os flows dentro
  requirements.txt            # requests, pandas, boto3
  deploy.py                   # registra os deployments de coleta e indenização
  flows/
    coleta.py                 # flow coleta_dados + tasks de captura
    indenizacao.py            # flow indenizacao + regras de decisão
    storage.py                # grava/lê o resultado do dia no MinIO

carteira.csv                  # carteira de apólices (uma linha por apólice)
```

Componentes:

- **Prefect Server + Postgres**: orquestra deployments, agendamentos e estados
  das runs. Postgres guarda os metadados.
- **Work pool `lab_05`** (tipo `process`): criado pelo serviço `prefect-init`.
- **Worker**: processo que executa os flows. O código dos flows vai **dentro da
  imagem** do worker (`Dockerfile.worker`).
- **MinIO (S3)**: storage compartilhado. O resultado de cada dia fica em
  `s3://<bucket>/<data>/coleta.json` e `s3://<bucket>/<data>/indenizacao.json`.
- **Automation** (configurada na UI): no evento da coleta entrar em `Completed`,
  dispara o deployment da indenização passando a data de referência.

Fluxo de um dia:

```
06:00 (America/Sao_Paulo)
   │
   ▼
coleta_dados  ──map──►  captura_clima (por município, em paralelo)
   │                      Open-Meteo + OpenWeatherMap
   │  grava s3://.../<data>/coleta.json
   ▼
Completed ──► Automation ──► indenizacao(data_ref)
                                 │ lê s3://.../<data>/coleta.json
                                 │ cruza com carteira.csv
                                 ▼ grava s3://.../<data>/indenizacao.json
```

---

## Como subir e executar

### Pré-requisitos

- Docker e Docker Compose.
- Uma API key do [OpenWeatherMap](https://openweathermap.org/current).

### 1. Configurar variáveis de ambiente

Copie o modelo e preencha com os seus valores:

```bash
cp prefect-scheduler/.env-example prefect-scheduler/.env
```

O `.env` define as credenciais do Postgres e do MinIO e o nome do bucket.
**A API key do OpenWeatherMap não vai no `.env`** — ela é criada como Secret
Block na UI (passo 4).

### 2. Subir o server, o Postgres, o work pool e o MinIO

```bash
docker compose -f prefect-scheduler/docker-compose.yaml up -d
```

Aguarde o server ficar saudável. A UI fica em http://localhost:4200 e o console
do MinIO em http://localhost:9001.

### 3. Subir o worker e registrar os deployments

```bash
docker compose -f prefect-worker/docker-compose.yaml up -d --build
```

Isso sobe o `prefect-worker` (fica Online no pool `lab_05`) e o `worker-init`,
que roda `deploy.py` uma vez para registrar os deployments `clima-coleta` e
`clima-indenizacao`, depois encerra.

### 4. Criar o Secret Block com a API key

Na UI (**Blocks → Secret**), crie um Secret Block chamado **`open-weather`** com
a sua API key do OpenWeatherMap. O código a carrega em tempo de execução:

```python
api_key = Secret.load("open-weather").get()
```

A chave nunca aparece no código nem no repositório. O valor fica mascarado na UI.

### 5. Configurar a Automation

Na UI (**Automations**), crie uma Automation:

- **Trigger**: run do deployment `clima-coleta` entra no estado `Completed`.
- **Action**: run o deployment `clima-indenizacao`, passando a data de
  referência como parâmetro `data_ref`.

Assim a indenização só roda quando a coleta termina com sucesso, e somente
nesse caso.

### Executar manualmente (opcional)

```bash
# dispara uma run da coleta agora
docker compose -f prefect-worker/docker-compose.yaml exec prefect-worker \
  prefect deployment run 'coleta_dados/clima-coleta'
```

---

## Decisões por problema da situação

| Problema (piloto) | Decisão | Por quê |
|---|---|---|
| **Não termina a tempo** (consultas uma a uma, meta de 400 municípios) | `captura_clima.map(...)` paraleliza a captura entre municípios; cada município é consultado **uma única vez** (`drop_duplicates` por município). | A paralelização é do próprio Prefect, não de threads manuais. Consultar o município uma vez (não por apólice) reduz chamadas e escala para 400 municípios. |
| **Um erro para tudo** (API falha num município e o script inteiro para) | `.map(..., return_state=True)`: falha de um município é registrada e a coleta continua. Se **mais de 20%** falharem, o flow termina com falha. | Falha pontual não pode derrubar o dia inteiro; falha sistêmica (API fora do ar, chave inválida) deve, sim, abortar e avisar. |
| **Dados perdidos** (notebook desligado, sem coleta) | Agendamento no Prefect: coleta todo dia às **06:00**, timezone **America/Sao_Paulo**, rodando em worker no Docker. | Não depende de uma única máquina ligada. O agendamento é da plataforma. |
| **Pagamento indevido** (estação com defeito registrou 0 mm) | Duas fontes independentes (Open-Meteo e OpenWeatherMap). Se a temperatura atual diferir **mais de 3 °C**, o município é marcado **suspeito** e vai para **conferência manual**, sem gerar indenização. | Conferir uma fonte com a outra detecta estação/sensor com defeito antes de pagar. |
| **Sem prova** (produtor contestou e não havia registro) | O resultado de cada dia (clima por município e decisão por apólice) é gravado no MinIO, **identificado pela data**: `s3://<bucket>/<data>/coleta.json` e `.../indenizacao.json`. | Auditoria: dá para mostrar exatamente quais dados foram usados num dia. Acessível a qualquer worker. |
| **Chave exposta** (API key no código, circulando por e-mail) | A API key do OpenWeatherMap fica num **Secret Block** (`open-weather`), carregado em runtime. O erro da API é tratado **sem** `raise_for_status()`, para a URL com a chave não vazar nos logs. | A chave não aparece no código, no repositório nem nos logs. |

---

## Regras de decisão (indenização)

- **Indenização**: apólice com `acumulado_30d < limite_chuva_mm`.
  Valor = `valor_segurado × fator`.
- **Alerta**: `limite ≤ acumulado ≤ 1,2 × limite` **e** previsão de menos de
  5 mm nos 7 dias. (Perto do gatilho e sem chuva à vista.)
- **Conferência manual**: apólices de municípios **suspeitos** ou **com falha**.
  Não geram indenização nem alerta.

---

## Observações técnicas

- **Prefect 3.7.6** em Docker (server com Postgres, workers num work pool),
  como no laboratório.
- O código dos flows vai **dentro da imagem** do worker.
- Entre os dois pipelines trafega apenas a data de referência; os dados ficam
  no storage. (Variables do Prefect aceitam no máximo 5.000 caracteres, por
  isso o payload não vai em Variable.)
- Tasks de captura têm novas tentativas automáticas (`retries`).

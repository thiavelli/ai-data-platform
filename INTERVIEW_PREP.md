# Interview Prep — AI Data Engineer

Banco de perguntas + respostas para a entrevista técnica. Organizado por tema do escopo da vaga. Respostas curtas o suficiente pra falar em voz alta, com gancho pro projeto `ai-data-platform` quando der.

> Dica geral: sempre que possível, conecte com experiência real (CDC/VBAP, Databricks, modelagem SAP) e com o projeto deste repo. Mostra prática, não só teoria.

---

## 1. Fundamentos: ETL/ELT, Data Lake, Data Warehouse

**Q: Diferença entre ETL e ELT?**
ETL transforma antes de carregar (transform no caminho). ELT carrega cru e transforma dentro do destino (warehouse/lake). ELT venceu com cloud warehouses (BigQuery/Snowflake) porque storage é barato e o engine de query é potente — carrega raw, transforma com SQL/dbt. ELT dá reprocessamento fácil: o dado bruto fica guardado.

**Q: Data Lake vs Data Warehouse vs Lakehouse?**
- Lake: armazena qualquer formato (estruturado/não), schema-on-read, barato (S3/GCS). Bom pra ML e dado bruto.
- Warehouse: estruturado, schema-on-write, otimizado pra SQL analítico (BigQuery/Snowflake/Redshift).
- Lakehouse: junta os dois — tabelas ACID sobre o lake (Delta/Iceberg/Hudi). É o que uso no Databricks.

**Q: O que é Medallion Architecture?**
Bronze/Silver/Gold. Bronze = raw append-only (audit trail). Silver = limpo, deduplicado, conformado. Gold = curado, pronto pra consumo/ML. Cada camada sobe qualidade. No meu projeto, ingestão cai no Bronze, PySpark limpa+chunka pro Silver, curadoria+quality gate pro Gold.

**Q: Por que Parquet?**
Colunar → lê só colunas necessárias (menos I/O). Compressão boa. Predicate pushdown + partition pruning cortam custo de scan. Schema embutido. Padrão de fato em data lake.

---

## 2. Batch vs Streaming

**Q: Quando batch, quando streaming?**
Batch: volume alto, latência tolerável, backfills, reprocessamento (ex: agregação diária). Streaming: baixa latência, eventos contínuos (logs, cliques, fraude em tempo real). No projeto tenho os dois caindo no mesmo Bronze — batch pra arquivos, Kafka pra eventos.

**Q: Explica delivery semantics (at-least-once, at-most-once, exactly-once).**
- At-most-once: pode perder, não duplica (commit antes de processar).
- At-least-once: nunca perde, pode duplicar (commit depois de processar).
- Exactly-once: nem perde nem duplica — caro, precisa transações/idempotência.
No meu consumer: commit do offset *após* write durável = at-least-once. Dedup no Silver por content_hash torna effectively-once. Já tratei isso na prática num CDC SAP (delete+insert no mesmo segundo, tie-breaking determinístico).

**Q: O que é backpressure / como lida com consumer lento?**
Consumer lag cresce. Soluções: mais partições + mais consumers no group (paralelismo), micro-batch, aumentar throughput do processamento, ou desacoplar com buffer. Monitorar consumer lag é chave.

**Q: Kafka — partição, key, consumer group?**
Tópico dividido em partições (paralelismo + ordering por partição). Key decide partição (mesma key → mesma partição → ordem preservada). Consumer group: cada partição vai pra um consumer do group → escala horizontal. No producer eu key por content_hash pra dedup/ordering.

---

## 3. Spark / Processamento distribuído

**Q: Transformação vs ação? Lazy evaluation?**
Transformações (map, filter, join) são lazy — montam o DAG. Ação (count, collect, write) dispara execução. Lazy deixa o Catalyst otimizar o plano inteiro antes de rodar.

**Q: O que é shuffle e por que é caro?**
Redistribuição de dados entre partições/nós (groupBy, join, distinct). Caro: I/O de disco + rede + serialização. Minimizar: filtrar cedo, broadcast join pra tabela pequena, evitar groupBy desnecessário, particionar bem.

**Q: Data skew — o que é e como resolver?**
Distribuição desigual: uma partição/key concentra muito dado → uma task trava o job. Sintoma: 99% das tasks rápidas, 1 eterna. Fix: salting (espalhar key quente), broadcast join, AQE (Adaptive Query Execution) skew join handling, repartition. Já enfrentei lógica pesada de partição no Databricks.

**Q: Broadcast join?**
Tabela pequena replicada pra todos os executors → evita shuffle da tabela grande. Spark faz auto abaixo de `spark.sql.autoBroadcastJoinThreshold`. Ótimo pra dimensão pequena × fato grande.

**Q: repartition vs coalesce?**
repartition: full shuffle, aumenta/diminui partições, balanceia. coalesce: só diminui, sem shuffle completo (junta partições) — mais barato pra reduzir antes de escrever.

**Q: cache/persist — quando?**
Quando reusa o mesmo DataFrame várias vezes (iterativo, múltiplas ações). Evita recomputar o DAG. Cuidado com memória; usar storage level certo.

---

## 4. SQL avançado / Modelagem

**Q: Window functions — pra que?**
Cálculo sobre janela de linhas sem colapsar (ROW_NUMBER, RANK, LAG/LEAD, running sum). Uso pra deduplicar (ROW_NUMBER particionado, pega rn=1), comparar com linha anterior, ranking. Fiz isso pra pegar a última versão de cada item num CDC.

**Q: Star schema vs Data Vault?**
Star: fato central + dimensões desnormalizadas. Simples, rápido pra BI. Data Vault: hubs/links/satellites, mais normalizado, auditável, bom pra integração de muitas fontes e histórico. Star pra consumo, Vault pra camada de integração corporativa.

**Q: SCD Type 1 vs 2?**
Type 1: sobrescreve (sem histórico). Type 2: versiona — nova linha com valid_from/valid_to + flag current. Type 2 quando precisa de histórico (ex: endereço do cliente ao longo do tempo). Já implementei tracking de mudança com versionamento.

**Q: Como otimizar uma query lenta?**
Ler o plano de execução (EXPLAIN). Checar: full scan vs index/partition pruning, joins na ordem certa, filtros empurrados (pushdown), evitar SELECT *, evitar funções na coluna do WHERE (quebra index), particionar/clusterizar tabela. Em warehouse: particionar por data, clusterizar por coluna de filtro frequente.

**Q: Idempotência num pipeline — por quê?**
Rerun não duplica nem corrompe. Conseguir com: overwrite por partição, MERGE/upsert por chave, dedup por hash. Crucial pra retries do Airflow e backfill.

---

## 5. IA: Embeddings, RAG, Vector DB

**Q: O que é um embedding?**
Vetor denso que representa o significado semântico do texto. Significados parecidos → vetores próximos. Ex: all-MiniLM-L6-v2 gera 384 dims. Permite busca semântica, não lexical.

**Q: O que é RAG e por que usar?**
Retrieval-Augmented Generation: recupera trechos relevantes de uma base e passa como contexto pro LLM gerar resposta fundamentada. Reduz alucinação, traz conhecimento atualizado/privado sem retreinar o modelo. Pipeline: chunk → embed → indexa em vector DB → na query, embed a pergunta → top-k por similaridade → monta prompt → LLM responde.

**Q: Por que vector DB e não SQL LIKE?**
LIKE é match lexical (string). Vector DB faz busca semântica por similaridade de cosseno sobre embeddings — acha "carro" buscando "automóvel". Necessário quando o sentido importa, não as palavras exatas.

**Q: Chunking — qual estratégia e por quê?**
Quebra o doc em pedaços pra caber no contexto e melhorar precisão da recuperação. Fixed-size com overlap (no projeto: 800 chars, 120 overlap) preserva contexto na fronteira. Alternativas: por sentença/parágrafo, semântico. Trade-off: chunk grande = mais contexto mas menos preciso; pequeno = preciso mas pode perder contexto.

**Q: Cosine similarity — como funciona aqui?**
Mede ângulo entre vetores (independe de magnitude). Se normalizo os vetores (L2), inner product = cosseno → busca por produto interno fica eficiente (FAISS IndexFlatIP). É o que faço no build_index.

**Q: FAISS vs pgvector vs Pinecone/Weaviate?**
FAISS: lib em memória, local, rápido, sem servidor — bom pra dev/protótipo. pgvector: extensão Postgres, junta vetor + dados relacionais, bom quando já tem Postgres. Pinecone/Weaviate: serviços gerenciados, escalam, metadata filtering, HNSW — bom pra prod em escala. No projeto uso FAISS local com swap planejado pra pgvector.

**Q: Como avalia qualidade de um RAG?**
Retrieval: precision@k, recall@k (os chunks certos vieram?). Geração: faithfulness/groundedness (resposta fiel ao contexto?), answer relevance. Ferramentas: RAGAS. Também eval humano em casos críticos.

**Q: O que é reranking?**
Após top-k inicial (rápido, recall alto), um modelo cross-encoder reordena por relevância fina (precision alta). Recupera 50, reranqueia pros 5 melhores. Melhora qualidade do contexto.

---

## 6. Feature Store

**Q: O que é e por que existe?**
Camada central de features pra ML. Resolve: reuso entre times/modelos, consistência treino/serving (mesma lógica de feature offline e online — evita training-serving skew), e point-in-time correctness (não vazar futuro no treino). Ex: Feast, Tecton.

**Q: Online vs offline store?**
Offline: histórico, batch, treino (warehouse/parquet). Online: baixa latência, última feature, inference (Redis/key-value). Mesma feature, dois stores.

**Q: Point-in-time join?**
Junta features no valor que tinham *no momento do evento*, não o atual. Evita data leakage no treino. Feature store cuida disso.

---

## 7. DataOps / Qualidade / Governança

**Q: Como garante qualidade de dados?**
Testes em camadas: schema tests (not null, unique, tipos) no dbt; expectations (Great Expectations/Soda) pra ranges/distribuição; quality gates entre Medallion (Silver→Gold filtra lixo). Alertas em falha. Data contracts entre produtor/consumidor.

**Q: O que é data lineage e por que importa?**
Rastrear origem→transformações→destino do dado. Importa pra debug, impacto de mudança, compliance/auditoria. dbt gera lineage automático via ref().

**Q: Versionamento de dados?**
Código: git. Dados: snapshots particionados, Delta/Iceberg time travel, ou ferramentas tipo LakeFS/DVC. Permite reproduzir resultado de uma data passada.

**Q: Como governa dado sensível (PII)?**
Mascaramento/tokenização, RLS (row-level security), criptografia em repouso e trânsito, controle de acesso por role, catálogo com classificação. Em SAP lidei com dados de negócio sensíveis.

**Q: Como otimiza custo de storage/processamento?**
Storage: Parquet colunar, particionamento, lifecycle (cold → tier barato), dedup. Processamento: filtrar cedo, evitar shuffle, autoscaling, spot instances, cache de embeddings, materializar só o necessário. Monitorar custo por job.

---

## 8. Infra / Cloud

**Q: Docker vs Kubernetes?**
Docker: empacota app+deps num container (roda igual em qualquer lugar). K8s: orquestra muitos containers — scheduling, scaling, self-healing, service discovery. Docker = unidade, K8s = orquestrador.

**Q: Airflow — conceitos chave?**
DAG (grafo de tasks), operator (unidade de trabalho), scheduler, retries/backoff, idempotência, sensors, XCom (passar dado entre tasks), backfill. No projeto orquestro raw→bronze→silver→gold→dbt→index com retries.

**Q: Airflow vs Prefect vs Dagster?**
Airflow: maduro, ecossistema enorme, padrão de mercado. Prefect: mais Pythonic, dinâmico, DX melhor. Dagster: asset-oriented, foca em data assets + lineage + testabilidade. Sei Airflow; conceitos transferem.

---

## 9. Comportamental / Sistêmico

**Q: Como você previne gargalos antes de virarem problema?**
Monitoro métricas (consumer lag, duração de job, custo, skew). Defino SLAs. Testo com volume realista. Faço o pipeline idempotente e observável desde o início. Pensamento sistêmico: olho o fluxo ponta a ponta, não só minha task.

**Q: Conte um problema difícil de dados que resolveu.**
(Use o caso real CDC/VBAP): delete+insert no mesmo timestamp causava registro fantasma. Diagnostiquei ROW_NUMBER não-determinístico no tie-breaking. Implementei tie-break determinístico (deleção como prioridade 2) → item recriado aparece ativo, não deletado. Validei em ambiente teste antes de prod. Mostra: debug sistemático, atenção a detalhe, cuidado com prod.

---

## Perguntas pra VOCÊ fazer no fim (mostra senioridade)
- Qual o volume/latência dos dados? Batch, streaming ou ambos?
- Que stack de vector DB / LLM já usam ou pretendem?
- Como está a maturidade de DataOps hoje (testes, CI/CD, observabilidade)?
- Qual o maior gargalo de dados do time hoje?
- Como é a colaboração entre Data Eng e os AI/ML Engineers?

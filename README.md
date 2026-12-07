# Observatório de Emendas Parlamentares · UNIVAG

Painel acadêmico interativo que acompanha a execução financeira das emendas parlamentares e o tempo até o primeiro pagamento. A versão web usa a mesma camada Gold da entrega em Power BI. A paleta é inspirada no gov.br.

**[Abrir o painel](https://samuel-athr.github.io/observatorio-emendas-univag/)** · **[Explorar o primeiro pagamento](https://samuel-athr.github.io/observatorio-emendas-univag/#chance)**

## Projeto de extensão

O Observatório foi desenvolvido no Centro Universitário de Várzea Grande (UNIVAG), no **Projeto Extensionista Integrador VI – Implementação de Inteligência de Negócios**, turma **ENS241AM**, no segundo semestre de 2026. O Termo de Parceria e Compromisso de Extensão (Anexo I), datado de 22 de outubro de 2026, apresenta a proposta **Da Emenda ao Resultado**.

**Equipe extensionista:** João Vitor da Silva Costa, José Bento Abreu da Cruz e Samuel Arthur de Marques Ferreira. **Orientação:** Prof. Germano Manente Neto. A identificação da equipe e do orientador segue o Anexo I.

A demanda surgiu de duas perguntas de interesse público: quanto do valor empenhado chega a ser pago e quanto tempo leva até o primeiro pagamento? O termo propõe estudar Cuiabá e Várzea Grande em relação a Mato Grosso e ao Brasil. No painel publicado, o filtro **UF de aplicação → MT** permite comparar o estado com o conjunto nacional. A cobertura documental da entrega vai de 2020 a 2026, dentro do horizonte de 2014 a 2026 previsto para o diagnóstico inicial.

### Escopo e requisitos

O Anexo 2 denomina o projeto **Sistema de Inteligência de Negócios e Análise de Dados de Emendas Parlamentares**. O diagnóstico começou pelo arquivo consolidado de emendas do Portal da Transparência. A equipe identificou três cuidados antes de calcular os indicadores: preservar a acentuação na leitura dos CSV, interpretar os separadores monetários brasileiros e tratar os campos vazios. A análise do tempo até o pagamento também utiliza documentos de despesa com datas e fases de execução.

| Requisito do Anexo 2 | Aplicação no projeto |
| --- | --- |
| RF01 · Importação e tratamento | Carregar os arquivos, normalizar colunas, converter valores e tratar nulos. |
| RF02 · Modelagem dimensional | Relacionar tabelas de fatos e dimensões para consultar execução, autoria e destino dos recursos. |
| RF03 · Visualização de indicadores | Exibir empenhado, liquidado e pago. O escopo cita estado, partido ou autor. Na versão web, há filtro por UF e análise por autor. |
| RNF01 · Desempenho | Preparar os agregados na Gold e na exportação para que o navegador consiga aplicar filtros localmente. |
| RNF02 · Usabilidade | Apresentar nomes legíveis, unidades, filtros e explicações de leitura para cidadãos, gestores e analistas. |

### Responsabilidades e carga horária

O Anexo I atribui à UNIVAG a orientação e a avaliação acadêmica. Aos estudantes cabem a execução das atividades de campo e o cuidado com as informações recebidas. À entidade parceira cabem o apoio ao diagnóstico, a validação da frequência e a avaliação do impacto social. O termo prevê **18 horas de orientação e mentoria** e **pelo menos 32 horas de campo autônomo**.

O Anexo 2 apresenta uma **estimativa de 120 horas para o projeto**, distribuídas pelas fases abaixo. Essa estimativa descreve o planejamento do trabalho. A comprovação da frequência de campo é tratada separadamente no termo.

| Fase | Horas estimadas |
| --- | ---: |
| Concepção e planejamento | 10 |
| Diagnóstico e análise exploratória | 15 |
| Engenharia de dados e ETL | 30 |
| Desenvolvimento e visualização em BI | 35 |
| Validação e testes | 10 |
| Documentação e fechamento | 20 |
| **Total** | **120** |

## Como explorar

| Página | O que permite analisar |
| --- | --- |
| Visão geral | Combine ano, UF de aplicação e tipo. Clique na barra de um ano, no nome de um tipo ou na sigla de uma UF para filtrar os cartões. Use **Limpar filtros** para voltar ao conjunto completo. |
| Ciclo da despesa | Compare as medianas de dias entre empenho, liquidação e pagamento por ano do primeiro empenho. |
| Risco e previsibilidade | Consulte o status de execução, a idade dos saldos em aberto e a proporção acumulada do valor pago. |
| Chance de primeiro pagamento | Selecione o ano do primeiro empenho e os meses de espera. Clique nas barras para ver quantas emendas sustentam a taxa. |
| Transferências especiais | Explore as situações dos planos, os registros e os valores impedidos por UF. |
| Prazos das parcerias | Consulte os vencimentos cadastrados e a distribuição dos valores por UF. |
| Destino e autores | Compare regiões, autores e tipos de emenda por valor empenhado. |
| Qualidade dos dados | Confira as linhas aprovadas, a quarentena e as ocorrências das regras. |

## Como interpretar os indicadores

O **empenhado** registra o compromisso orçamentário. O **liquidado** registra a verificação do direito do credor. O **total pago** soma os pagamentos do exercício e os restos a pagar pagos. O saldo apresentado é a diferença entre empenhado e total pago. A contagem de emendas usa chaves distintas no recorte selecionado.

A **frequência histórica de primeiro pagamento** responde a uma pergunta condicional. Entre as emendas que chegaram a um marco de espera sem receber e puderam ser observadas por mais 90 dias, qual proporção recebeu o primeiro pagamento nesse período? Os meses representam intervalos de 30 dias desde o primeiro empenho. Um primeiro pagamento pode ser parcial. A medida descreve um grupo histórico e o tempo de espera pode incluir períodos anteriores ao vencimento contratual.

Na entrega com referência em **12/11/2026**, após seis meses de espera, **3.531 de 10.977 emendas (32,2%)** receberam nos 90 dias seguintes. Com o filtro de ano em **2020**, foram **998 de 3.948 (25,3%)**. Os demais anos podem ter menos marcos disponíveis em razão do tempo de acompanhamento.

## Dados e arquitetura

1. O Airflow coordena a extração dos ZIPs do Portal da Transparência. A Bronze preserva as colunas da origem e registra a procedência.
2. Na Silver, o Spark padroniza os tipos, executa as regras e encaminha registros com erro à quarentena. As tabelas são gravadas em Delta Lake.
3. A Gold consolida os fatos e dimensões. A validação compara as tabelas e os indicadores antes de liberar os arquivos para consumo.
4. O Power BI lê a exportação Gold. O script `exportar.py` seleciona o lote aprovado com execução concluída mais recente e calcula os agregados que o navegador usa.
5. O GitHub Pages serve os arquivos estáticos de `docs/`. O visitante consegue consultar o retrato publicado sem conta, servidor de dados ou licença de Power BI.

O lote de referência é `006a2117bc04ed96e87b`. Os [comprovantes da execução e da reconciliação](evidencias/) permitem consultar os anos cobertos, as contagens por tabela, a data de referência e as diferenças encontradas.

## Executar localmente

Abra `docs/index.html` no navegador, mantendo os arquivos da pasta juntos. Para testar com HTTP, execute na raiz do repositório:

```powershell
python -m http.server 8000 --bind 127.0.0.1 --directory docs
```

Abra [localhost na porta 8000](http://127.0.0.1:8000/). O site usa HTML, CSS e JavaScript e dispensa uma etapa de compilação.

## Atualizar o lote publicado

Para gerar a Gold com Docker Desktop, siga o [guia do lakehouse](lakehouse/README.md). O processamento exige as entradas de origem descritas nesse guia. Os ZIPs de entrada, os Parquet e o PBIX são mantidos fora do repositório público. Para a conferência do recorte original de 2023–2026, o fluxo também exige a referência Parquet daquele retrato. Para reproduzir a entrega histórica 2020–2026, use os arquivos correspondentes ao retrato de novembro de 2026.

Se já dispõe de um lote Gold aprovado, basta colocar sua pasta dentro de `lakehouse/resultado/`, com os Parquet, `qualidade_regras.csv`, `execucao_airflow.json` e `reconciliacao.json`. Na raiz do projeto, com Python 3.11 ou superior:

```powershell
python -m venv .venv
.\.venv\Scripts\python -m pip install -r requirements.txt
.\.venv\Scripts\python exportar.py lakehouse/resultado
```

O exportador atualiza `docs/dados.js` e confere as somas financeiras, o número de emendas e as contagens de primeiro pagamento por coorte. Abra o painel e confira **Sobre os dados**. Revise os comprovantes e atualize os exemplos deste documento quando mudar o lote de referência.

## Publicar

O Pages está configurado para publicar a pasta **/docs** da branch **main**. Um envio para essa branch com alterações no site inicia a publicação. Para conferir o progresso, abra **Actions → pages build and deployment**. Em um fork, habilite **Settings → Pages → Deploy from a branch → main → /docs** e ajuste os links deste README.

## Verificação de ponta a ponta

- Em **Visão geral**, selecione **2022**, **MT** e **Bancada**. O lote de referência apresenta **11 emendas**, **R$ 201,90 milhões empenhados** e **R$ 173,12 milhões pagos**.
- Clique em **Limpar filtros**. A contagem geral volta a **46.612**.
- Em **Chance de primeiro pagamento**, compare os resultados de seis meses com os dois exemplos acima.
- No celular, deslize horizontalmente o menu de análises para acessar as oito páginas. As tabelas extensas também permitem rolagem.

## Estrutura do repositório

| Caminho | Conteúdo |
| --- | --- |
| `docs/` | Site publicado, logotipo da UNIVAG e dados agregados |
| `exportar.py` | Seleção do lote, agregação, filtros cruzados e conferências |
| `lakehouse/dags/` | Orquestração do fluxo |
| `lakehouse/sql/` | Regras de qualidade e consultas de transformação |
| `lakehouse/referencia/` | Reconstrução independente para comparação |
| `evidencias/` | Comprovantes do lote de referência |

**Fontes:** [Portal da Transparência — dados abertos](https://portaldatransparencia.gov.br/download-de-dados) · [Padrão Digital de Governo — referência visual](https://www.gov.br/ds).

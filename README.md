# Importador RAIS (.7z -> MySQL)

Script Python para extrair arquivos RAIS compactados em `.7z`, ler os arquivos internos com `polars`, criar tabelas no MySQL automaticamente e carregar os dados em lotes.

Arquivo principal: `src/arq_importa_rais.py`

## Objetivo

Automatizar a carga de arquivos públicos da RAIS em um banco MySQL com:

- criação automática de tabela de destino
- mapeamento automático de tipos
- controle de reprocessamento por arquivo interno
- registro de sucesso/erro em tabela de controle

## Estrutura esperada do projeto

```text
Projeto_RAIS/
|-- dados/
|   |-- *.7z
|   `-- arq_extract/        # criado/uso do script na extração
|-- src/
|   `-- arq_importa_rais.py
|-- .env
|-- .env.example
`-- README.md
```

## Requisitos

- Python 3.10+
- MySQL acessível pela máquina de execução
- Pacotes Python:
  - `polars`
  - `py7zr`
  - `pymysql`
  - `python-dotenv`

Instalação rápida:

```bash
pip install polars py7zr pymysql python-dotenv
```

## Configuração do ambiente (`.env`)

Copie `.env.example` para `.env` e preencha:

```env
MYSQL_HOST=seu_host
MYSQL_PORT=3306
MYSQL_DB=seu_banco
MYSQL_USER=seu_usuario
MYSQL_PASSWORD=sua_senha
```

Variáveis obrigatórias:

- `MYSQL_HOST`
- `MYSQL_PORT`
- `MYSQL_DB`
- `MYSQL_USER`
- `MYSQL_PASSWORD`

Se faltar alguma, o script encerra no início.

## Como executar

1. Coloque os arquivos `.7z` em `dados/`.
2. Garanta que o `.env` está preenchido.
3. Execute:

```bash
python src/arq_importa_rais.py
```

## Fluxo de processamento

1. Valida conexão com MySQL.
2. Garante existência da tabela de controle `tb_controle_importacao_rais`.
3. Para cada `*.7z` em `dados/`:
4. Extrai arquivos para `dados/arq_extract`.
5. Para cada arquivo interno extraído:
6. Lê CSV com tentativa de separador (`;`, `|`, `,`, `\t`) e escolhe o de maior número de colunas.
7. Normaliza nomes de coluna e cria tabela destino se não existir.
8. Insere dados em lotes (`BATCH_SIZE = 10000`).
9. Registra status `SUCCESS` ou `ERROR` na tabela de controle.

## Regras de nome das tabelas

- Nome base vem do arquivo `.7z`.
- Prefixo fixo: `tb_arq_`.
- Normalização:
  - minúsculas
  - remoção de caracteres especiais
  - remoção de acentos
  - truncamento quando necessário

Exemplo:

- `RAIS_VINC_PUB_NORTE.7z` -> `tb_arq_rais_vinc_pub_norte`

## Regras de nome das colunas

As colunas do arquivo são sanitizadas antes do `CREATE TABLE`:

- remove acentos/cedilha (`ã -> a`, `ç -> c`, `é -> e`, etc.)
- troca caracteres não alfanuméricos por `_`
- remove `_` no início/fim
- converte para minúsculo
- se começar com número, prefixa com `c_`
- limita a 64 caracteres (limite de identificador no MySQL)
- se houver nomes duplicados após sanitização, adiciona sufixo incremental (`_2`, `_3`, ...)

## Mapeamento de tipos (`polars` -> MySQL)

- `Int8/16/32` -> `INT`
- `Int64` -> `BIGINT`
- `UInt8/16/32` -> `INT UNSIGNED`
- `UInt64` -> `BIGINT UNSIGNED`
- `Float32` -> `FLOAT`
- `Float64` -> `DOUBLE`
- `Boolean` -> `TINYINT(1)`
- `Date` -> `DATE`
- `Datetime` -> `DATETIME`
- `Time` -> `TIME`
- `Binary` -> `LONGBLOB`
- `Decimal` -> `DECIMAL(38,10)`
- Demais tipos -> `VARCHAR(255)`

## Tabela de controle

Tabela: `tb_controle_importacao_rais`

Campos principais:

- `zip_name`
- `inner_file`
- `table_name`
- `rows_imported`
- `status` (`SUCCESS` ou `ERROR`)
- `error_msg`
- `import_date`

Chave primária composta:

- (`zip_name`, `inner_file`)

## Estratégia de reprocessamento

Para cada arquivo interno:

- Se já existe `SUCCESS` e a quantidade de linhas atual for igual ao controle: não reimporta.
- Se já existe `SUCCESS` mas a quantidade divergir: executa `TRUNCATE TABLE` e importa novamente.
- Em caso de falha: rollback da transação atual e registro de `ERROR`.

## Logs e saída

- Log em arquivo: `import_arquivos_rais_log`
- Log no console: habilitado
- Ao final, exibe duração total da execução

## Parâmetros importantes no código

Em `src/arq_importa_rais.py`:

- `BATCH_SIZE = 10000`: tamanho dos lotes de insert
- `CSV_ENCODING = "windows-1252"`
- `MAX_IDENTIFIER_LEN = 64`
- `ZIP_DIR = BASE_DIR / "dados"`
- `DIR_EXTRACT = ZIP_DIR / "arq_extract"`

## Pontos de atenção

- O script processa apenas arquivos com extensão `.7z` em `dados/`.
- A pasta de extração `dados/arq_extract` precisa existir/estar acessível.
- O script usa `CREATE TABLE IF NOT EXISTS`; não faz `ALTER TABLE` se o layout mudar.
- A reconciliação de divergência usa `TRUNCATE TABLE` da tabela destino.

## Exemplo de execução

```bash
python src/arq_importa_rais.py
```

Saídas esperadas:

- Conexão MySQL validada
- Mensagens de extração por `.7z`
- Mensagens de importação por arquivo interno
- Resumo final com tempo de execução

## Melhorias sugeridas

- Criar `requirements.txt` com versões fixas.
- Parametrizar `BATCH_SIZE` por variável de ambiente.
- Implementar rotação de logs.
- Limpar automaticamente `dados/arq_extract` ao final.
- Adicionar testes de sanitização e mapeamento de tipos.

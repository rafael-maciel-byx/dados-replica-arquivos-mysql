import logging
import os
import re
import sys
import tempfile
import unicodedata
from datetime import datetime
from pathlib import Path

import polars as pl
import py7zr
import pymysql
from dotenv import load_dotenv

# Resolve a raiz do projeto e carrega variaveis de ambiente.
BASE_DIR = Path(__file__).resolve().parents[1]
load_dotenv(BASE_DIR / ".env")

print("\n==================================================")
print("Iniciando importacao arquivos receita")
print("==================================================")

inicio_execucao = datetime.now()


# Variaveis 
ZIP_DIR = BASE_DIR / "dados"
DIR_EXTRACT = ZIP_DIR / "arq_extract"
BATCH_SIZE = 10000
CSV_SEPARATOR = ";" # separador mais comun nos scripts
CSV_ENCODING = "windows-1252"
MAX_IDENTIFIER_LEN = 64

# cria o registro de logging simples( melhorar esse aqui para o que gera o arquivo de log se esse script for executado mais vzs)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.FileHandler("import_arquivos_rais_log"),
        logging.StreamHandler(sys.stdout)
        ]
)

if not ZIP_DIR.exists():
    print("\nNao foi encontrado o caminho referente aos arquivos 7z")
    logging.error("Nao foi encontrado o caminho referente aos arquivos 7z")
    sys.exit(1)

# captura as variaveis do arquivo .env
host_mysql = os.getenv("MYSQL_HOST")
port_mysql = os.getenv("MYSQL_PORT")
banco_mysql = os.getenv("MYSQL_DB")
usuario_mysql = os.getenv("MYSQL_USER")
senha_mysql = os.getenv("MYSQL_PASSWORD")

missing_env = [
    k
    for k, v in {
        "MYSQL_HOST": host_mysql,
        "MYSQL_PORT": port_mysql,
        "MYSQL_DATABASE (or MYSQL_DB)": banco_mysql,
        "MYSQL_USER": usuario_mysql,
        "MYSQL_PASSWORD": senha_mysql,
    }.items()
    if not v
]

# valida se todas as variaveis que vem do arquivo .env foram informadas
if missing_env:
    print(f"\nVariaveis ausentes no .env: {', '.join(missing_env)}")
    logging.error(f"Variaveis ausentes no .env: {', '.join(missing_env)}")
    sys.exit(1)

# monta a string de conexão
DB_CONFIG = {
    "host": host_mysql,
    "user": usuario_mysql,
    "password": senha_mysql,
    "database": banco_mysql,
    "port": int(port_mysql),
    "autocommit": False,
}


def test_connection(db_config):
    """Valida conectividade com o MySQL antes de iniciar a carga."""
    try:
        conn = pymysql.connect(**db_config)
        with conn.cursor() as cursor:
            cursor.execute("SELECT 1")
            cursor.fetchone()
        conn.close()
        print("\nConexao com MySQL estabelecida com sucesso")
        logging.info("Conexao com MySQL OK")
    except Exception as e:
        print(f"\nErro ao conectar no MySQL: {e}")
        logging.error(f"Erro de conexao MySQL: {e}")
        sys.exit(1)


def normalize_zip_name(name):
    """Normaliza nome do arquivo para uso no nome da tabela."""
    base = name.lower().replace(".7z", "").replace(".zip", "")
    return re.sub(r"\d+$", "", base)


def sanitize_identifier(name: str) -> str:
    """Sanitiza identificadores SQL e limita ao tamanho maximo do MySQL."""
    normalized = (
        unicodedata.normalize("NFKD", name.strip())
        .encode("ascii", "ignore")
        .decode("ascii")
    )
    value = re.sub(r"\W+", "_", normalized).strip("_").lower() # substitui o espaço por _
    if not value:
        value = "coluna"
    # aqui ele valida se a coluna começa com numero se ele começar ele adiciona 'c' na frente 
    if value[0].isdigit():
        value = f"c_{value}"
    value = value[:MAX_IDENTIFIER_LEN] # essa variavel limita o tamanho do nome da coluna
    return value


def map_polars_to_mysql(dtype: pl.DataType) -> str:
    """Converte tipo detectado pelo Polars para tipo SQL equivalente."""
    if dtype in (pl.Int8, pl.Int16, pl.Int32):
        return "INT"
    if dtype == pl.Int64:
        return "BIGINT"
    if dtype in (pl.UInt8, pl.UInt16, pl.UInt32):
        return "INT UNSIGNED"
    if dtype == pl.UInt64:
        return "BIGINT UNSIGNED"
    if dtype == pl.Float32:
        return "FLOAT"
    if dtype == pl.Float64:
        return "DOUBLE"
    if dtype == pl.Boolean:
        return "TINYINT(1)"
    if dtype == pl.Date:
        return "DATE"
    if dtype == pl.Datetime:
        return "DATETIME"
    if dtype == pl.Time:
        return "TIME"
    if dtype == pl.Binary:
        return "LONGBLOB"
    if isinstance(dtype, pl.Decimal):
        return "DECIMAL(38,10)"
    return "VARCHAR(255)"

def contar_total_data_frame(df: pl.DataFrame) -> int:
    """Retorna total de linhas de um DataFrame Polars."""
    rows = len(df)
    return rows

def define_table_columns(df: pl.DataFrame):
    """Gera mapeamento de colunas originais e definicao SQL da tabela."""
    used = {}
    mapping = {}
    columns = []

    # verifica o nome original da coluna, chama a função de remover espaços, limita o tamanho do nome da coluna e retona para o dataframe
    for original_name, dtype in df.schema.items():

        # chama a função que valida e ajusta o nome da coluna 
        base_name = sanitize_identifier(original_name)
        # adiciona o id contador ao nome da coluna para caso alguma coluna duplicar o nome
        idx = used.get(base_name, 0)
        used[base_name] = idx + 1

        # faz a validação se a coluna ainda não existe ele mantem somente o nome normal 
        if idx == 0:
            final_name = base_name[:MAX_IDENTIFIER_LEN]
        else:
            # se a coluna já existe ele adiciona um _contador exe _2, _3, ... ao fim do nome da coluna assim garante que não vai duplicar.
            suffix = f"_{idx + 1}" 
            max_base = MAX_IDENTIFIER_LEN - len(suffix) # garante que o nome com o _contador fiquem dentro do limite de caracters para onome da coluna
            final_name = f"{base_name[:max_base]}{suffix}"

        # cria um dicionario de mapeamento das colunas.
        mapping[original_name] = final_name
        columns.append((final_name, map_polars_to_mysql(dtype)))

    return mapping, columns


def already_imported(cursor, zip_name, inner_file):
    """Retorna status SUCCESS e total de linhas registradas no controle."""
    cursor.execute(
        """
        SELECT status, rows_imported
        FROM tb_controle_importacao_rais
        WHERE zip_name=%s AND inner_file=%s
        LIMIT 1
        """,
        (zip_name, inner_file),
    )
    row = cursor.fetchone()
    if not row:
        return False, 0

    status, rows_imported = row
    return status == "SUCCESS", int(rows_imported or 0)


def register_control(cursor, zip_name, inner_file, table, rows, status, error=None):
    """Insere/atualiza o status de importacao na tabela de controle."""
    cursor.execute(
        """
        INSERT INTO tb_controle_importacao_rais
        (zip_name, inner_file, table_name, rows_imported, status, error_msg)
        VALUES (%s,%s,%s,%s,%s,%s)
        ON DUPLICATE KEY UPDATE
            rows_imported=VALUES(rows_imported),
            status=VALUES(status),
            error_msg=VALUES(error_msg),
            import_date=CURRENT_TIMESTAMP
        """,
        (zip_name, inner_file, table, rows, status, error),
    )



def ensure_control_table(cursor, conn):
    """Cria a tabela de controle caso ela ainda nao exista."""
    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS tb_controle_importacao_rais (
            zip_name VARCHAR(255) NOT NULL,
            inner_file VARCHAR(500) NOT NULL,
            table_name VARCHAR(255) NOT NULL,
            rows_imported BIGINT DEFAULT 0,
            status VARCHAR(20) NOT NULL,
            error_msg TEXT NULL,
            import_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
            PRIMARY KEY (zip_name, inner_file)
        )
        """
    )
    conn.commit()


def create_table(cursor, table, columns):
    """Cria tabela de destino com base nas colunas inferidas."""
    cols_sql = ",\n".join([f"`{col}` {dtype}" for col, dtype in columns])
    cursor.execute(f"CREATE TABLE IF NOT EXISTS `{table}` ({cols_sql})")
    logging.info(f"\nTabela {table} pronto para uso!")


def truncate_table(cursor, conn, table):
    """Trunca a tabela quando houver divergencia de contagem de linhas."""
    cursor.execute(f"TRUNCATE TABLE `{table}`")
    logging.info(f"{table} foi truncada!")
    conn.commit()


def read_polars_csv(file_path: Path) -> pl.DataFrame:
    """Le CSV tentando inferir o separador com melhor abertura de colunas."""
    separators = [CSV_SEPARATOR, "|", ",", "\t"]
    best_sep = CSV_SEPARATOR
    best_width = 0

    # esse for faz uma verificação do separador, ele tenta verificar o retono de separadores do arquivo para assim carregar o df 
    # porem vale a pena verificar depois se as tabelas ficaram OK
    logging.info("\nDefinindo separador...")
    for sep in separators:
        try:
            preview = pl.read_csv(
                file_path,
                has_header=True,
                separator=sep,
                encoding=CSV_ENCODING,
                n_rows=200,
                infer_schema_length=500,
                ignore_errors=True,
            )
            if preview.width > best_width:
                best_width = preview.width
                best_sep = sep
        except Exception:
            continue
    logging.info(f"O separador definido foi: {best_sep}")
    return pl.read_csv(
        file_path,
        has_header=True,
        separator=best_sep,
        encoding=CSV_ENCODING,
        infer_schema_length=20000,
        ignore_errors=False,
    )


def insert_dataframe_in_batches(cursor, conn, table, df: pl.DataFrame, batch_size: int):
    """Insere dados em lotes para reduzir uso de memoria e locks longos."""

    # captura as colunas.
    col_names = df.columns
    # cria a lista referente ao insert
    col_list_sql = ",".join([f"`{c}`" for c in col_names])

    #define o values a ser inserido
    placeholders = ",".join(["%s"] * len(col_names))

    # cria a query de execução do insert.
    sql = f"INSERT INTO `{table}` ({col_list_sql}) VALUES ({placeholders})"

    total = 0

    # faz o insert conforme a quantidade definida no batch_size, assim não sobrecarrega a conexão
    logging.info(f"\nIniciando a importação dos dados na tabela: {table}")
    for chunk in df.iter_slices(n_rows=batch_size):
        rows = chunk.rows(named=False)
        if not rows:
            continue
        cursor.executemany(sql, rows)
        conn.commit()
        total += len(rows)

    return total 



def process_inner_file(cursor, conn, zip_name: str, inner_file: str, path: Path):
    """Processa um arquivo interno do .7z: leitura, DDL, carga e controle."""

    # essa variavel captura o nome do aquivo .7z sem a extenção pois ele será usado para definir o nome da tabela
    key = normalize_zip_name(zip_name)

    logging.info(f"Processando o arquivo: {inner_file} do {zip_name}")

    # Definindo o nome da tabela com o prefixa tb_arq pq os arquivos começam todos como RAIS 
    table = f"tb_arq_{sanitize_identifier(key)}"

    # aqui eu verifico se a tabela já existe e se ela existe eu faço uma validação dos registros que foram importados, se eles são iguais
    # o scripts não importa mas se são diferentes ele trunca a tabela e insere novamente, util em caso de erro
    imported_success, imported_rows = already_imported(cursor, zip_name, inner_file)
    try:
        df = read_polars_csv(path)
        total_df_rows = contar_total_data_frame(df)
        if imported_success and imported_rows == total_df_rows:
            msg = (
                f"Arquivo ja importado e validado: {zip_name} -> {inner_file} "
                f"(rows={total_df_rows})"
            )
            print(msg)
            logging.info(msg)
            return
        if imported_success and imported_rows != total_df_rows:
            msg = (
                f"Divergencia de linhas em {zip_name} -> {inner_file}: "
                f"controle={imported_rows}, arquivo={total_df_rows}. "
                "Tabela sera truncada e reimportada."
            )
            print(msg)
            logging.warning(msg)
            truncate_table(cursor, conn, table)
  
        # as o ajuste de colunas Nan para null, isso só é valido em colunas numericas
        float_cols = [c for c, d in df.schema.items() if d in (pl.Float32, pl.Float64)]
        if float_cols:
            df = df.with_columns([pl.col(c).fill_nan(None) for c in float_cols])
        
        # define as colunas que em no df e cria um mapeamento. 
        rename_map, table_columns = define_table_columns(df)

        # aqui ele renomeia as colunas pq o script mapeia o create table e no banco ele limita em 64 caracters o nome da coluna.
        df = df.rename(rename_map)

        # Chamando o create table 
        create_table(cursor, table, table_columns)
        conn.commit()

        # aqui ele chama o insert do dataframe no banco e retorna o total de registros inseridos.
        total = insert_dataframe_in_batches(cursor, conn, table, df, BATCH_SIZE)

        # grava na tabela de controle a execução
        register_control(cursor, zip_name, inner_file, table, total, "SUCCESS")
        conn.commit()

        print(f"Tabela {table} carregada com sucesso. Registros: {total}")
        logging.info(f"{zip_name} | {inner_file} | SUCCESS | rows={total}")

    except Exception as e:
        conn.rollback()
        # se der erro na execução ele cai para cá e registra. 
        register_control(cursor, zip_name, inner_file, table, 0, "ERROR", str(e)[:1000])
        conn.commit()

        print(f"Erro ao carregar tabela {table}: {e}")
        logging.error(f"{zip_name} | {inner_file} | ERROR | {e}")

def main():
    """Executa o fluxo completo de extracao e importacao dos arquivos .7z."""

    # testa a conexão
    test_connection(DB_CONFIG)

    # cria a engine de conexão
    conn = pymysql.connect(**DB_CONFIG)
    cursor = conn.cursor()
    #garante se a tabela de controle está criada
    ensure_control_table(cursor, conn)

    print("\nIniciando processamento dos arquivos .7z...")

    #iniciando a leitura dos arquivos 
    try:
        for zip_file in ZIP_DIR.glob("*.7z"):
                
                nomes = []
            
                try:
                    #with tempfile.TemporaryDirectory() as : # essa função faz a criação de um local temp para a extração dos dados, depois é excluido
                    with py7zr.SevenZipFile(zip_file, mode="r") as z:
                    # capturando os nomes dos arquivos dentro dos zip
                    
                        nomes = z.getnames()
                        # z.extract(path=tempfile) # esse usa o caminho temporario
                        z.extract(path=DIR_EXTRACT)
                        logging.info(f"Extraindo o arquivo {zip_file}")
                    
                except OSError as e:
                        erro = str(e)

                        if '[Errno 28]' in erro or 'no space left on device' in erro.lower():
                            print("ERROR ao extrair: falta de armazenamento disponivel para a extração do arquivo")
                        else:
                            print(f"ERRO inesperado, parando a execução")
                            print(f"Detalhe:{erro}")
                        
                        print("Interrompendo a importação!")
                        sys.exit(1)
                except py7zr.exceptions.Bad7zFile as e:
                        logging.error(f"ERRO O arquivo '{zip_file.name}' está corrompido ou não é um arquivo 7z válido.")
                        logging.error(f"  Detalhe: {e}")
                        logging.warning("Pulando para o próximo arquivo .7z...")

                except Exception as e:
                        print("ERRO inesperado finalizando!")
                        print(e)
                        sys.exit(1)


                for nome in nomes:
                    caminho = Path(DIR_EXTRACT) / nome
                    if caminho.is_dir():
                        continue
                    # chama o processamento do arquivo, vale resaltar que o polars passa o df inteiro, então monitorar se vai dar BO em grandes volumes
                    process_inner_file(cursor, conn, zip_file.name, nome, caminho)
    finally:
        cursor.close()
        conn.close()

    fim_execucao = datetime.now()
    duracao = fim_execucao - inicio_execucao

    print("==================================================")
    print(f"Tempo de execucao {duracao}")
    print("Importacao finalizada")
    print("==================================================")


if __name__ == "__main__":
    main()




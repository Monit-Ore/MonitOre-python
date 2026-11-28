"""Teste rápido de conexão MySQL (sem credenciais hardcoded)."""

import os
from getpass import getpass

import mysql.connector


def main():
    host = os.getenv("DB_HOST") or os.getenv("MYSQL_HOST") or input("host do mysql: ")
    port = int(os.getenv("DB_PORT") or os.getenv("MYSQL_PORT") or "3306")
    user = os.getenv("DB_USER") or os.getenv("MYSQL_USER") or input("usuário do mysql: ")
    password = os.getenv("DB_PASSWORD") or os.getenv("MYSQL_PASSWORD") or getpass("senha do mysql: ")
    database = os.getenv("DB_NAME") or os.getenv("MYSQL_DATABASE") or "monitore"

    try:
        conexao = mysql.connector.connect(
            host=host,
            port=port,
            user=user,
            password=password,
            database=database,
        )
        if conexao.is_connected():
            print("conexão com o banco realizada com sucesso")
        conexao.close()
    except mysql.connector.Error as erro:
        print(f"erro na conexão: {erro}")


if __name__ == "__main__":
    main()

"""Sincroniza o tratamento e gera um ZIP portavel, sem credenciais ou DLLs."""

import hashlib
from importlib.metadata import version
import json
from pathlib import Path
import zipfile


def main():
    import mysql.connector

    pasta = Path(__file__).resolve().parent
    origem = pasta.parent / "etl unificada" / "tratamento_unificado.py"
    copia = pasta / "tratamento_unificado.py"
    # A copia local usa silver/gold; o bucket de deploy usa prata/ouro.
    conteudo = origem.read_text(encoding="utf-8-sig").replace(
        "silver/", "prata/"
    ).replace("gold/", "ouro/").replace('"silver"', '"prata"').replace(
        '"gold"', '"ouro"'
    ).replace("silver -> gold", "prata -> ouro").encode("utf-8")
    copia.write_bytes(conteudo)
    pacote_mysql = Path(mysql.connector.__file__).resolve().parent.parent
    destino = pasta / "tratamento_unificado_prata_ouro.zip"
    with zipfile.ZipFile(destino, "w", compression=zipfile.ZIP_DEFLATED) as pacote:
        pacote.writestr("tratamento_unificado.py", conteudo)
        # Apenas Python puro: exclui DLLs Windows, extensoes e caches.
        for arquivo in sorted(pacote_mysql.rglob("*.py")):
            if "__pycache__" not in arquivo.parts:
                pacote.write(arquivo, (Path("mysql") / arquivo.relative_to(pacote_mysql)).as_posix())
        pacote.writestr("pacote-tratamento.json", json.dumps({
            "handler": "tratamento_unificado.lambda_handler",
            "origem": "etl unificada/tratamento_unificado.py",
            "sha256": hashlib.sha256(conteudo).hexdigest(),
            "prefixos": {"entrada": "prata/", "saida": "ouro/"},
            "mysql-connector-python": version("mysql-connector-python"),
            "mysql_modo": "Python puro (use_pure=True)",
            "boto3": "fornecido pelo runtime AWS Lambda",
        }, ensure_ascii=False, indent=2))
    print(f"Codigo: {copia}")
    print(f"ZIP: {destino} ({destino.stat().st_size} bytes)")
    print("Handler: tratamento_unificado.lambda_handler")


if __name__ == "__main__":
    main()

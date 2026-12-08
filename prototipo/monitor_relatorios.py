"""Recebe e resume relatórios JSON enviados pelo Módulo 4 via UDP."""

from __future__ import annotations

import argparse
import json
import socket
import sys


def resumir_datagrama(datagrama: bytes) -> str:
    """Produz uma linha legível para um datagrama de relatório 101/1."""
    try:
        pacote = json.loads(datagrama)
    except (UnicodeDecodeError, json.JSONDecodeError) as erro:
        return f"Datagrama inválido ({type(erro).__name__}, {len(datagrama)} bytes)"
    if not isinstance(pacote, dict):
        return f"Datagrama ignorado: raiz JSON do tipo {type(pacote).__name__}"

    uri = pacote.get("URI", "sem URI")
    sequencia = pacote.get("sequencia", "?")
    parte = pacote.get("parte", 1)
    partes = pacote.get("partes", 1)
    registros = pacote.get("registros", [])
    if not isinstance(registros, list):
        return f"{uri} seq={sequencia} parte={parte}/{partes}: registros inválidos"

    geral = next(
        (registro for registro in registros if isinstance(registro, dict) and registro.get("tipo") == "geral"),
        None,
    )
    resumo: list[str] = []
    if geral is not None:
        resumo.append(f"total={geral.get('total', '?')} janela={geral.get('janela', '?')}")

    for registro in registros:
        if not isinstance(registro, dict):
            continue
        tipo = registro.get("tipo")
        if tipo == "regra":
            resumo.append(
                f"{registro.get('id', '?')} total={registro.get('total', '?')} "
                f"janela={registro.get('janela', '?')}"
            )
        elif tipo == "estado":
            resumo.append(
                f"{registro.get('id', '?')} estado={registro.get('situacao', '?')}"
            )

    detalhes = "; ".join(resumo) if resumo else "sem registros resumíveis"
    return f"{uri} seq={sequencia} parte={parte}/{partes}: {detalhes}"


def _argumentos(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Ouve relatórios UDP do Módulo 4 e mostra um resumo por datagrama."
    )
    parser.add_argument("--host", default="127.0.0.1", help="interface local para escutar")
    parser.add_argument("--porta", type=int, default=12346, help="porta de saída configurada no M4")
    parser.add_argument(
        "--quantidade",
        type=int,
        default=0,
        help="quantidade de datagramas; 0 continua até Ctrl+C",
    )
    args = parser.parse_args(argv)
    if not args.host.strip():
        parser.error("--host não pode ser vazio")
    if not 1 <= args.porta <= 65535:
        parser.error("--porta precisa estar entre 1 e 65535")
    if args.quantidade < 0:
        parser.error("--quantidade não pode ser negativa")
    return args


def main(argv: list[str] | None = None) -> int:
    args = _argumentos(argv)
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as receptor:
            receptor.bind((args.host.strip(), args.porta))
            print(
                f"Ouvindo relatórios UDP em {args.host.strip()}:{args.porta}. "
                "Use Ctrl+C para parar.",
                flush=True,
            )
            recebidos = 0
            while args.quantidade == 0 or recebidos < args.quantidade:
                datagrama, origem = receptor.recvfrom(65_507)
                recebidos += 1
                print(
                    f"[{recebidos}] de {origem[0]}:{origem[1]} "
                    f"{resumir_datagrama(datagrama)}",
                    flush=True,
                )
    except KeyboardInterrupt:
        print("Monitor encerrado.")
    except OSError as erro:
        print(f"Falha no receptor de relatórios: {erro}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

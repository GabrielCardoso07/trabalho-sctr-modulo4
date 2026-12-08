"""Emite no localhost os eventos 101/1 e 101/2 do Módulo 2 de referência."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import math
import socket
import sys
from time import sleep


def _agora_utc() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def montar_trip_referencia(
    *, id_mu: int, id_evento: int, funcao: str, corrente: float, ajuste: float
) -> tuple[bytes, bytes, bytes]:
    """Cria as 3 cópias do 101/1 no esquema documentado pelo M2 de referência."""
    if isinstance(id_mu, bool) or not isinstance(id_mu, int) or not 1 <= id_mu <= 254:
        raise ValueError("id_mu precisa estar entre 1 e 254")
    if isinstance(id_evento, bool) or not isinstance(id_evento, int) or id_evento < 0:
        raise ValueError("id_evento precisa ser inteiro não negativo")
    if funcao not in {"50", "51"}:
        raise ValueError("funcao precisa ser 50 ou 51")
    if any(isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v) or v < 0
           for v in (corrente, ajuste)):
        raise ValueError("corrente e ajuste precisam ser números finitos não negativos")

    medida = _agora_utc()
    recebida = _agora_utc()
    pacotes: list[bytes] = []
    for copia in range(1, 4):
        pacote = {
            "uri": "101/1",
            "versaoSchema": "1.0",
            "evento": "TRIP",
            "idOrigem": "M2",
            "numPct": copia,
            "idMU": id_mu,
            "svID": f"MU{id_mu:02d}",
            "idEventoProtecao": id_evento,
            "copia": copia,
            "funcao": funcao,
            "fase": "A",
            "corrente": round(float(corrente), 3),
            "ajuste": float(ajuste),
            "timeStampingMedida": medida,
            "timeStampingRecepcao": recebida,
            "timeStampingTrip": _agora_utc(),
            "teste": True,
        }
        pacotes.append(json.dumps(pacote, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
    return tuple(pacotes)  # type: ignore[return-value]


def montar_fim_evento_referencia(
    *, id_mu: int, id_evento: int, funcao: str, duracao_ms: int
) -> bytes:
    """Cria o pacote `101/2` que encerra o evento de proteção."""
    if isinstance(id_mu, bool) or not isinstance(id_mu, int) or not 1 <= id_mu <= 254:
        raise ValueError("id_mu precisa estar entre 1 e 254")
    if isinstance(id_evento, bool) or not isinstance(id_evento, int) or id_evento < 0:
        raise ValueError("id_evento precisa ser inteiro não negativo")
    if funcao not in {"50", "51"}:
        raise ValueError("funcao precisa ser 50 ou 51")
    if isinstance(duracao_ms, bool) or not isinstance(duracao_ms, int) or duracao_ms < 0:
        raise ValueError("duracao_ms precisa ser inteiro não negativo")
    pacote = {
        "uri": "101/2",
        "versaoSchema": "1.0",
        "evento": "FIM_EVENTO",
        "idOrigem": "M2",
        "numPct": 4,
        "idMU": id_mu,
        "svID": f"MU{id_mu:02d}",
        "idEventoProtecao": id_evento,
        "funcao": funcao,
        "timeStampingFim": _agora_utc(),
        "duracaoMs": duracao_ms,
        "teste": True,
    }
    return json.dumps(pacote, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Envia os eventos M2 101/1 de referência e, opcionalmente, o 101/2."
    )
    parser.add_argument("--destino", default="127.0.0.1", help="IP do receptor do M4")
    parser.add_argument("--porta", type=int, default=12345, help="porta UDP do receptor do M4")
    parser.add_argument("--id-mu", type=int, default=7)
    parser.add_argument("--id-evento", type=int, default=42)
    parser.add_argument("--funcao", choices=("50", "51"), default="50")
    parser.add_argument("--corrente", type=float, default=41.237)
    parser.add_argument("--ajuste", type=float, default=30.0)
    parser.add_argument("--com-fim-evento", action="store_true", help="envia também o 101/2 após a espera")
    parser.add_argument("--espera-fim-ms", type=int, default=300)
    args = parser.parse_args(argv)
    if not args.destino.strip() or not 1 <= args.porta <= 65535:
        parser.error("destino e porta UDP precisam ser válidos")
    if not math.isfinite(args.corrente) or not math.isfinite(args.ajuste):
        parser.error("corrente e ajuste precisam ser finitos")
    if args.espera_fim_ms < 0:
        parser.error("espera-fim-ms não pode ser negativo")

    destino = (args.destino.strip(), args.porta)
    try:
        trip = montar_trip_referencia(
            id_mu=args.id_mu, id_evento=args.id_evento, funcao=args.funcao,
            corrente=args.corrente, ajuste=args.ajuste,
        )
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as transmissor:
            for indice, datagrama in enumerate(trip):
                transmissor.sendto(datagrama, destino)
                if indice < 2:
                    sleep(0.001)
            if args.com_fim_evento:
                sleep(args.espera_fim_ms / 1000)
                transmissor.sendto(
                    montar_fim_evento_referencia(
                        id_mu=args.id_mu,
                        id_evento=args.id_evento,
                        funcao=args.funcao,
                        duracao_ms=args.espera_fim_ms,
                    ),
                    destino,
                )
    except (OSError, ValueError) as erro:
        print(f"Falha ao montar ou enviar pacote M2: {erro}", file=sys.stderr)
        return 1
    fim = " e 1 FIM_EVENTO" if args.com_fim_evento else ""
    print(f"Enviados 3 TRIPs M2 de referência{fim} para {destino[0]}:{destino[1]}.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

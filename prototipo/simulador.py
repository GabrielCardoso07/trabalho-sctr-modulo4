"""Gera pacotes JSON de M1, M2 e M3 para testar o Módulo 4 em localhost."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import math
import socket
import sys
from time import sleep
from uuid import uuid4

from .protocolo import codificar_json_utf8


_ESTADOS_M2 = ("normal", "trip", "indisponivel")


def montar_pacotes_simulados(
    *,
    id_mu: int,
    sequencia: int,
    intervalo_ms: int,
    corrente_a: float,
    estado_m2: str,
    monitorada: bool,
    sessao_execucao: str,
) -> dict[str, bytes]:
    """Monta um datagrama válido para cada módulo, usando o contrato provisório."""
    if isinstance(id_mu, bool) or not isinstance(id_mu, int) or id_mu < 0:
        raise ValueError("id_mu precisa ser um inteiro não negativo")
    if isinstance(sequencia, bool) or not isinstance(sequencia, int) or sequencia < 1:
        raise ValueError("sequencia precisa ser um inteiro positivo")
    if isinstance(intervalo_ms, bool) or not isinstance(intervalo_ms, int) or intervalo_ms < 1:
        raise ValueError("intervalo_ms precisa ser um inteiro positivo")
    if isinstance(corrente_a, bool) or not isinstance(corrente_a, (int, float)):
        raise ValueError("corrente_a precisa ser numérica")
    try:
        corrente = float(corrente_a)
    except (OverflowError, ValueError) as erro:
        raise ValueError("corrente_a está fora do intervalo aceito") from erro
    if not math.isfinite(corrente):
        raise ValueError("corrente_a precisa ser finita")
    if estado_m2 not in _ESTADOS_M2:
        raise ValueError(f"estado_m2 precisa ser um destes valores: {', '.join(_ESTADOS_M2)}")
    if not isinstance(monitorada, bool):
        raise ValueError("monitorada precisa ser booleana")
    if not isinstance(sessao_execucao, str) or not sessao_execucao.strip():
        raise ValueError("sessao_execucao precisa ser um identificador não vazio")
    sessao_base = sessao_execucao.strip()
    if len(sessao_base) > 29:
        raise ValueError("sessao_execucao pode ter no máximo 29 caracteres")

    timestamp = (
        datetime.now(timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )
    comum = {
        "versao": 1,
        "idMU": id_mu,
        "numPct": sequencia,
        "timestampUtc": timestamp,
    }
    return {
        "m1": codificar_json_utf8(
            {
                **comum,
                "URI": "99/1",
                "origemModulo": 1,
                "sessaoOrigem": f"{sessao_base}-m1",
                "freqEnvioMS": intervalo_ms,
                "medidas": [
                    {
                        "fase": "A",
                        "corrente": corrente,
                        "tensao": 127.0,
                        "tipoMedida": "RMS",
                        "unidadeCorrente": "A",
                        "unidadeTensao": "V",
                    }
                ],
            }
        ),
        "m2": codificar_json_utf8(
            {
                **comum,
                "URI": "protecao/estado",
                "origemModulo": 2,
                "sessaoOrigem": f"{sessao_base}-m2",
                "funcao": "50",
                "estado": estado_m2,
            }
        ),
        "m3": codificar_json_utf8(
            {
                **comum,
                "URI": "supervisor/estado",
                "origemModulo": 3,
                "sessaoOrigem": f"{sessao_base}-m3",
                "monitorada": monitorada,
            }
        ),
    }


def _argumentos(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Envia pacotes simulados M1/M2/M3 para o Módulo 4 via UDP."
    )
    parser.add_argument("--destino", default="127.0.0.1", help="IP do receptor M4")
    parser.add_argument("--porta", type=int, default=12345, help="porta UDP do receptor M4")
    parser.add_argument("--id-mu", type=int, default=7, help="identificador da MU")
    parser.add_argument(
        "--modulo",
        choices=("todos", "m1", "m2", "m3"),
        default="todos",
        help="módulo simulado (padrão: todos)",
    )
    parser.add_argument(
        "--quantidade", type=int, default=20, help="ciclos a enviar; cada ciclo manda um pacote por módulo selecionado"
    )
    parser.add_argument(
        "--intervalo-ms", type=int, default=100, help="intervalo entre ciclos (padrão: 100 ms)"
    )
    parser.add_argument(
        "--corrente-a", type=float, default=350.0, help="corrente RMS da fase A em ampères"
    )
    parser.add_argument(
        "--estado-m2", choices=_ESTADOS_M2, default="trip", help="estado enviado pelo M2"
    )
    parser.add_argument(
        "--monitorada",
        choices=("sim", "nao"),
        default="sim",
        help="estado lógico enviado pelo M3",
    )
    args = parser.parse_args(argv)
    if not args.destino.strip():
        parser.error("--destino não pode ser vazio")
    if not 1 <= args.porta <= 65535:
        parser.error("--porta precisa estar entre 1 e 65535")
    if args.id_mu < 0:
        parser.error("--id-mu precisa ser não negativo")
    if args.quantidade < 1:
        parser.error("--quantidade precisa ser positiva")
    if args.intervalo_ms < 1:
        parser.error("--intervalo-ms precisa ser positivo")
    if not math.isfinite(args.corrente_a):
        parser.error("--corrente-a precisa ser finita")
    return args


def main(argv: list[str] | None = None) -> int:
    args = _argumentos(argv)
    modulos = ("m1", "m2", "m3") if args.modulo == "todos" else (args.modulo,)
    # O protocolo aceita até 32 caracteres em sessaoOrigem; o sufixo do módulo ocupa 3.
    sessao = uuid4().hex[:29]
    enviados = {modulo: 0 for modulo in modulos}
    destino = (args.destino.strip(), args.porta)

    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as transmissor:
            for sequencia in range(1, args.quantidade + 1):
                pacotes = montar_pacotes_simulados(
                    id_mu=args.id_mu,
                    sequencia=sequencia,
                    intervalo_ms=args.intervalo_ms,
                    corrente_a=args.corrente_a,
                    estado_m2=args.estado_m2,
                    monitorada=args.monitorada == "sim",
                    sessao_execucao=sessao,
                )
                for modulo in modulos:
                    transmissor.sendto(pacotes[modulo], destino)
                    enviados[modulo] += 1
                if sequencia < args.quantidade:
                    sleep(args.intervalo_ms / 1000)
    except OSError as erro:
        print(f"Falha ao enviar datagrama UDP: {erro}", file=sys.stderr)
        return 1

    resumo = ", ".join(f"{modulo.upper()}={quantidade}" for modulo, quantidade in enviados.items())
    print(
        f"Enviados {sum(enviados.values())} datagramas para "
        f"{destino[0]}:{destino[1]} ({resumo})."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

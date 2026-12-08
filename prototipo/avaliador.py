"""Núcleo numérico do avaliador de condições do Módulo 4.

Cada chamada a ``ContadorCondicao.processar`` representa uma medição nova,
válida, não duplicada e relevante para a condição. ``protocolo.py`` faz a
validação e o controle de sequência; ``processador.py`` integra as etapas.
"""

from dataclasses import dataclass, field
from math import isfinite
from operator import eq, gt, lt
from threading import Lock
from typing import Callable, Literal


Operador = Literal["<", "=", ">"]
Comparador = Callable[[float, float], bool]

_COMPARADORES: dict[str, Comparador] = {
    "<": lt,
    "=": eq,
    ">": gt,
}


def _numero_finito(nome: str, valor: object) -> float:
    """Converte um numero para float e rejeita bool, texto, NaN e infinito."""
    if isinstance(valor, bool) or not isinstance(valor, (int, float)):
        raise TypeError(f"{nome} precisa ser um numero inteiro ou decimal")

    try:
        numero = float(valor)
    except (OverflowError, ValueError) as erro:
        raise ValueError(f"{nome} está fora do intervalo numérico aceito") from erro
    if not isfinite(numero):
        raise ValueError(f"{nome} precisa ser finito")
    return numero


@dataclass(frozen=True)
class Condicao:
    """Uma comparacao numerica simples, como corrente > 300."""

    identificador: str
    operador: Operador
    limite: float

    def __post_init__(self) -> None:
        if not isinstance(self.identificador, str) or not self.identificador.strip():
            raise ValueError("A condicao precisa de um identificador")
        object.__setattr__(self, "identificador", self.identificador.strip())
        if len(self.identificador) > 32:
            raise ValueError("O identificador da condição pode ter até 32 caracteres")
        if not isinstance(self.operador, str) or self.operador not in _COMPARADORES:
            raise ValueError("O operador precisa ser '<', '=' ou '>'")
        object.__setattr__(self, "limite", _numero_finito("limite", self.limite))

    def avaliar(self, valor: float) -> bool:
        """Retorna se o valor recebido satisfaz a comparacao cadastrada."""
        numero = _numero_finito("valor recebido", valor)
        return _COMPARADORES[self.operador](numero, self.limite)


@dataclass
class ContadorCondicao:
    """Guarda estado atual e ocorrencias acumuladas por IED."""

    condicao: Condicao
    total: int = 0
    por_ied: dict[str, int] = field(default_factory=dict)
    estado_por_ied: dict[str, bool | None] = field(default_factory=dict)
    _lock: Lock = field(default_factory=Lock, init=False, repr=False, compare=False)

    def processar(self, id_ied: str, valor: float) -> bool:
        """Avalia uma mensagem nova e conta cada resultado verdadeiro."""
        if not isinstance(id_ied, str) or not id_ied.strip():
            raise ValueError("A mensagem precisa identificar o IED")
        id_ied = id_ied.strip()

        satisfeita = self.condicao.avaliar(valor)
        with self._lock:
            self.estado_por_ied[id_ied] = satisfeita

            if satisfeita:
                self.total += 1
                self.por_ied[id_ied] = self.por_ied.get(id_ied, 0) + 1

        return satisfeita

    def marcar_indeterminada(self, id_ied: str) -> None:
        """Marca que o dado mais recente desse IED está vencido ou indisponível."""
        if not isinstance(id_ied, str) or not id_ied.strip():
            raise ValueError("A mensagem precisa identificar o IED")
        with self._lock:
            self.estado_por_ied[id_ied.strip()] = None

    def snapshot(self) -> tuple[int, dict[str, int], dict[str, bool | None]]:
        """Retorna uma cópia consistente dos contadores e estados atuais."""
        with self._lock:
            return self.total, self.por_ied.copy(), self.estado_por_ied.copy()


if __name__ == "__main__":
    regra = Condicao(identificador="R001", operador=">", limite=300)
    contador = ContadorCondicao(condicao=regra)

    # Cada numero representa uma mensagem distinta da MU 7, em amperes.
    for corrente in (250, 350, 350, 200):
        resultado = contador.processar(id_ied="MU-7", valor=corrente)
        print(
            f"corrente={corrente} A | satisfeita={resultado} "
            f"| total={contador.total} | MU-7={contador.por_ied.get('MU-7', 0)}"
        )

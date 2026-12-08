"""Transporte UDP configurável para encaminhar as partes do relatório ao M3."""

from __future__ import annotations

from socket import AF_INET, SOCK_DGRAM, socket
from threading import Lock


_MAX_UDP_PAYLOAD = 65_507


class TransporteUdp:
    """Envia datagramas a um destino IPv4 fornecido na configuração.

    A classe não presume endereço ou porta do Módulo 3. O chamador informa o
    destino confirmado pelo grupo, e pode passá-la como callback ao publicador.
    """

    def __init__(self, host: str, porta: int) -> None:
        if not isinstance(host, str) or not host.strip():
            raise ValueError("host precisa ser um endereço IPv4 não vazio")
        if isinstance(porta, bool) or not isinstance(porta, int) or not 1 <= porta <= 65535:
            raise ValueError("porta precisa ser um inteiro entre 1 e 65535")
        self.host = host.strip()
        self.porta = porta
        self._socket = socket(AF_INET, SOCK_DGRAM)
        self._lock = Lock()
        self._fechado = False

    def __call__(self, datagramas: tuple[bytes, ...]) -> None:
        """Envia todas as partes em ordem; lança erro se qualquer envio falhar."""
        if not isinstance(datagramas, tuple) or not datagramas:
            raise ValueError("datagramas precisa ser uma tupla não vazia")
        if any(not isinstance(dado, bytes) or not dado for dado in datagramas):
            raise TypeError("cada datagrama precisa ser bytes não vazio")
        if any(len(dado) > _MAX_UDP_PAYLOAD for dado in datagramas):
            raise ValueError("datagrama excede o payload máximo de UDP/IPv4")

        with self._lock:
            if self._fechado:
                raise RuntimeError("O transporte UDP já foi fechado")
            for dado in datagramas:
                enviados = self._socket.sendto(dado, (self.host, self.porta))
                if enviados != len(dado):
                    raise OSError("O sistema não enviou o datagrama UDP completo")

    def fechar(self) -> None:
        """Fecha o socket; chamadas repetidas são seguras."""
        with self._lock:
            if not self._fechado:
                self._socket.close()
                self._fechado = True

    def __enter__(self) -> TransporteUdp:
        return self

    def __exit__(self, *_: object) -> None:
        self.fechar()

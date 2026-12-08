"""Receptor UDP configurável para entregar datagramas ao processador do M4."""

from __future__ import annotations

from collections.abc import Callable
from socket import AF_INET, SOCK_DGRAM, socket, timeout as SocketTimeout
from threading import Event, Lock, Thread


_MAX_UDP_PAYLOAD = 65_507


class ReceptorUdp:
    """Recebe datagramas em uma thread e repassa bytes ao callback informado."""

    def __init__(
        self,
        host: str,
        porta: int,
        processar: Callable[[bytes], object],
        *,
        timeout_s: float = 0.05,
    ) -> None:
        if not isinstance(host, str) or not host.strip():
            raise ValueError("host precisa ser um endereço IPv4 não vazio")
        if (
            isinstance(porta, bool)
            or not isinstance(porta, int)
            or not 0 <= porta <= 65535
        ):
            raise ValueError("porta precisa ser um inteiro entre 0 e 65535")
        if not callable(processar):
            raise TypeError("processar precisa ser uma função chamável")
        if isinstance(timeout_s, bool) or not isinstance(timeout_s, (int, float)) or timeout_s <= 0:
            raise ValueError("timeout_s precisa ser um número positivo")

        self.host = host.strip()
        self.porta = porta
        self._processar = processar
        self._timeout_s = float(timeout_s)
        self._parar = Event()
        self._lock = Lock()
        self._socket: socket | None = None
        self._thread: Thread | None = None
        self._recebidos = 0
        self._processados = 0
        self._falhas = 0
        self._erro: str | None = None
        self._endereco: tuple[str, int] | None = None

    def iniciar(self) -> None:
        """Vincula a porta e inicia a thread de recepção."""
        with self._lock:
            if self._thread is not None and self._thread.is_alive():
                raise RuntimeError("O receptor UDP já está em execução")
            self._parar.clear()
            servidor = socket(AF_INET, SOCK_DGRAM)
            try:
                servidor.bind((self.host, self.porta))
                servidor.settimeout(self._timeout_s)
            except Exception:
                servidor.close()
                raise
            endereco = servidor.getsockname()
            self._socket = servidor
            self._endereco = (str(endereco[0]), int(endereco[1]))
            self._thread = Thread(
                target=self._executar,
                name="receptor-udp-m4",
                daemon=True,
            )
            self._thread.start()

    def encerrar(self, timeout_s: float = 2.0) -> None:
        """Para a thread e fecha o socket dentro do prazo informado."""
        if isinstance(timeout_s, bool) or not isinstance(timeout_s, (int, float)) or timeout_s < 0:
            raise ValueError("timeout_s precisa ser um número não negativo")
        with self._lock:
            thread = self._thread
            self._parar.set()
        if thread is not None:
            thread.join(float(timeout_s))
            if thread.is_alive():
                raise TimeoutError("O receptor UDP não encerrou a tempo")
        with self._lock:
            if self._socket is not None:
                self._socket.close()
                self._socket = None

    @property
    def endereco(self) -> tuple[str, int] | None:
        with self._lock:
            return self._endereco

    @property
    def recebidos(self) -> int:
        with self._lock:
            return self._recebidos

    @property
    def processados(self) -> int:
        with self._lock:
            return self._processados

    @property
    def falhas(self) -> int:
        with self._lock:
            return self._falhas

    @property
    def erro(self) -> str | None:
        with self._lock:
            return self._erro

    def _executar(self) -> None:
        servidor = self._socket
        if servidor is None:
            return
        while not self._parar.is_set():
            try:
                datagrama, _origem = servidor.recvfrom(_MAX_UDP_PAYLOAD)
            except SocketTimeout:
                continue
            except OSError as erro:
                if not self._parar.is_set():
                    self._registrar_falha(erro)
                return

            with self._lock:
                self._recebidos += 1
            try:
                self._processar(datagrama)
            except Exception as erro:
                self._registrar_falha(erro)
            else:
                with self._lock:
                    self._processados += 1

    def _registrar_falha(self, erro: Exception) -> None:
        with self._lock:
            self._falhas += 1
            self._erro = f"{type(erro).__name__}: {erro}"

    def __enter__(self) -> ReceptorUdp:
        self.iniciar()
        return self

    def __exit__(self, *_: object) -> None:
        self.encerrar()

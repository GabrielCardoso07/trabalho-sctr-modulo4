"""Persistência das definições de condições do Módulo 4 em JSON local."""

from __future__ import annotations

from collections.abc import Iterable
import json
import os
from pathlib import Path
from tempfile import NamedTemporaryFile

from .avaliador import Condicao
from .condicao_composta import CondicaoComposta, PredicadoM4
from .processador import RegraNumericaM1


CondicaoCadastravel = RegraNumericaM1 | CondicaoComposta
_VERSAO_ARQUIVO = 1


class ErroArquivoCondicoes(ValueError):
    """Indica que o arquivo de condições está inválido ou não é compatível."""


class RepositorioCondicoes:
    """Carrega e salva definições, sem persistir estados nem contadores."""

    def __init__(self, caminho: str | Path | None = None) -> None:
        if caminho is None:
            caminho = Path(__file__).resolve().parent.parent / "dados" / "condicoes_m4.json"
        self.caminho = Path(caminho)

    def carregar(self) -> tuple[CondicaoCadastravel, ...]:
        """Devolve as condições salvas; arquivo ausente significa lista vazia."""
        try:
            conteudo = self.caminho.read_text(encoding="utf-8")
        except FileNotFoundError:
            return ()
        except OSError as erro:
            raise ErroArquivoCondicoes(f"Não foi possível ler {self.caminho}: {erro}") from erro
        except UnicodeError as erro:
            raise ErroArquivoCondicoes(f"O arquivo {self.caminho} não está codificado em UTF-8") from erro

        try:
            documento = json.loads(conteudo)
        except (json.JSONDecodeError, UnicodeError) as erro:
            raise ErroArquivoCondicoes(f"O arquivo {self.caminho} não contém JSON válido") from erro

        if not isinstance(documento, dict) or type(documento.get("versao")) is not int:
            raise ErroArquivoCondicoes("O arquivo de condições precisa ter uma versão inteira")
        if documento["versao"] != _VERSAO_ARQUIVO:
            raise ErroArquivoCondicoes(
                f"Versão {documento['versao']} do arquivo não é compatível; "
                f"a versão aceita é {_VERSAO_ARQUIVO}"
            )
        registros = documento.get("condicoes")
        if not isinstance(registros, list):
            raise ErroArquivoCondicoes("'condicoes' precisa ser uma lista")

        resultado: list[CondicaoCadastravel] = []
        ids: set[str] = set()
        for indice, registro in enumerate(registros, start=1):
            try:
                condicao = self._construir_condicao(registro)
            except (KeyError, TypeError, ValueError) as erro:
                raise ErroArquivoCondicoes(
                    f"Condição {indice} inválida no arquivo {self.caminho}: {erro}"
                ) from erro
            if condicao.identificador in ids:
                raise ErroArquivoCondicoes(
                    f"O identificador {condicao.identificador!r} aparece mais de uma vez"
                )
            ids.add(condicao.identificador)
            resultado.append(condicao)
        return tuple(resultado)

    def salvar(self, condicoes: Iterable[CondicaoCadastravel]) -> None:
        """Grava definições em JSON com substituição atômica do arquivo anterior."""
        registros: list[dict[str, object]] = []
        ids: set[str] = set()
        for condicao in condicoes:
            registro = self._serializar_condicao(condicao)
            identificador = str(registro["id"])
            if identificador in ids:
                raise ValueError(f"O identificador {identificador!r} aparece mais de uma vez")
            ids.add(identificador)
            registros.append(registro)

        documento = {"versao": _VERSAO_ARQUIVO, "condicoes": registros}
        texto = json.dumps(documento, ensure_ascii=False, indent=2, allow_nan=False) + "\n"
        self.caminho.parent.mkdir(parents=True, exist_ok=True)
        temporario: Path | None = None
        try:
            with NamedTemporaryFile(
                "w",
                encoding="utf-8",
                newline="\n",
                dir=self.caminho.parent,
                prefix=f".{self.caminho.name}.",
                suffix=".tmp",
                delete=False,
            ) as arquivo:
                temporario = Path(arquivo.name)
                arquivo.write(texto)
                arquivo.flush()
                os.fsync(arquivo.fileno())
            os.replace(temporario, self.caminho)
        except OSError as erro:
            raise OSError(f"Não foi possível salvar condições em {self.caminho}: {erro}") from erro
        finally:
            if temporario is not None:
                try:
                    temporario.unlink(missing_ok=True)
                except OSError:
                    pass

    @staticmethod
    def _predicado_para_json(predicado: PredicadoM4) -> dict[str, object]:
        return {
            "origem_modulo": predicado.origem_modulo,
            "id_ied": predicado.id_ied,
            "campo": predicado.campo,
            "operador": predicado.operador,
            "valor_esperado": predicado.valor_esperado,
            "fase": predicado.fase,
            "modalidade": predicado.modalidade,
            "unidade": predicado.unidade,
            "funcao": predicado.funcao,
        }

    @classmethod
    def _serializar_condicao(cls, condicao: CondicaoCadastravel) -> dict[str, object]:
        if isinstance(condicao, RegraNumericaM1):
            predicado = PredicadoM4(
                origem_modulo=1,
                id_ied=condicao.id_ied if condicao.id_ied is not None else 0,
                campo=condicao.campo,
                operador=condicao.condicao.operador,
                valor_esperado=condicao.condicao.limite,
                fase=condicao.fase,
                modalidade=condicao.modalidade,
                unidade=condicao.unidade,
            )
            return {
                "tipo": "m1_numerica",
                "id": condicao.identificador,
                "nome": condicao.nome,
                "qualquer_ied": condicao.id_ied is None,
                "predicados": [cls._predicado_para_json(predicado)],
            }
        if isinstance(condicao, CondicaoComposta):
            return {
                "tipo": "composta",
                "id": condicao.identificador,
                "nome": condicao.nome,
                "qualquer_ied": False,
                "predicados": [
                    cls._predicado_para_json(predicado)
                    for predicado in condicao.predicados
                ],
            }
        raise TypeError("Tipo de condição não suportado para persistência")

    @staticmethod
    def _construir_predicado(registro: object) -> PredicadoM4:
        if not isinstance(registro, dict):
            raise TypeError("predicado precisa ser um objeto")
        return PredicadoM4(
            origem_modulo=registro.get("origem_modulo"),  # type: ignore[arg-type]
            id_ied=registro.get("id_ied"),  # type: ignore[arg-type]
            campo=registro.get("campo"),  # type: ignore[arg-type]
            operador=registro.get("operador"),  # type: ignore[arg-type]
            valor_esperado=registro.get("valor_esperado"),  # type: ignore[arg-type]
            fase=registro.get("fase"),  # type: ignore[arg-type]
            modalidade=registro.get("modalidade"),  # type: ignore[arg-type]
            unidade=registro.get("unidade"),  # type: ignore[arg-type]
            funcao=registro.get("funcao"),  # type: ignore[arg-type]
        )

    @classmethod
    def _construir_condicao(cls, registro: object) -> CondicaoCadastravel:
        if not isinstance(registro, dict):
            raise TypeError("condição precisa ser um objeto")
        tipo = registro.get("tipo")
        identificador = registro.get("id")
        nome = registro.get("nome")
        qualquer_ied = registro.get("qualquer_ied", False)
        predicados_json = registro.get("predicados")
        if not isinstance(identificador, str) or not isinstance(nome, str):
            raise TypeError("id e nome precisam ser textos")
        if not isinstance(qualquer_ied, bool):
            raise TypeError("qualquer_ied precisa ser booleano")
        if not isinstance(predicados_json, list):
            raise TypeError("predicados precisa ser uma lista")
        predicados = tuple(cls._construir_predicado(item) for item in predicados_json)

        if tipo == "m1_numerica":
            if len(predicados) != 1 or predicados[0].origem_modulo != 1:
                raise ValueError("regra M1 simples precisa de exatamente um predicado M1")
            predicado = predicados[0]
            if qualquer_ied and predicado.id_ied != 0:
                raise ValueError("regra para qualquer IED deve usar o alvo interno 0")
            return RegraNumericaM1(
                condicao=Condicao(
                    identificador,
                    predicado.operador,
                    predicado.valor_esperado,
                ),
                campo=predicado.campo,
                fase=predicado.fase or "",
                modalidade=predicado.modalidade or "",
                unidade=predicado.unidade or "",
                id_ied=None if qualquer_ied else predicado.id_ied,
                nome=nome,
            )
        if tipo == "composta":
            if qualquer_ied:
                raise ValueError("condição composta não pode usar qualquer_ied")
            return CondicaoComposta(identificador, nome, predicados)
        raise ValueError(f"tipo de condição desconhecido: {tipo!r}")

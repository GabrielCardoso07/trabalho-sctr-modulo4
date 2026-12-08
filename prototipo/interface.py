"""Interface Tkinter para cadastrar condições e operar o protótipo do M4."""

from __future__ import annotations

import tkinter as tk
from tkinter import messagebox, ttk
from collections.abc import Callable

from .avaliador import Condicao
from .condicao_composta import CondicaoComposta, PredicadoM4, SnapshotCondicao
from .processador import ProcessadorM4, RegraNumericaM1, SnapshotRegraNumerica
from .persistencia import ErroArquivoCondicoes, RepositorioCondicoes
from .publicacao import MontadorRelatorioM4, PublicadorPeriodico
from .receptor_udp import ReceptorUdp
from .transporte import TransporteUdp


CondicaoCadastravel = RegraNumericaM1 | CondicaoComposta


def construir_predicado(
    *,
    modulo: str,
    id_ied: str,
    campo: str,
    operador: str,
    valor: str,
    fase: str = "A",
    modalidade: str = "RMS",
    unidade: str = "A",
    funcao: str = "50",
) -> PredicadoM4:
    """Converte os campos de um formulário em um predicado validado."""
    try:
        origem = int(modulo.removeprefix("M"))
        alvo = int(id_ied)
    except (AttributeError, ValueError) as erro:
        raise ValueError("Módulo e identificador do IED precisam ser válidos") from erro

    if origem == 1:
        try:
            limite = float(valor.strip().replace(",", "."))
        except ValueError as erro:
            raise ValueError("O limite M1 precisa ser numérico") from erro
        return PredicadoM4(
            origem,
            alvo,
            campo,
            operador,
            limite,
            fase=fase,
            modalidade=modalidade,
            unidade=unidade,
        )
    if origem == 2:
        return PredicadoM4(
            origem,
            alvo,
            "estado",
            "=",
            valor,
            funcao=funcao,
        )
    if origem == 3:
        if valor not in {"True", "False"}:
            raise ValueError("O valor M3 precisa ser True ou False")
        return PredicadoM4(origem, alvo, "monitorada", "=", valor == "True")
    raise ValueError("Escolha M1, M2 ou M3 como origem")


def construir_condicao(
    identificador: str,
    nome: str,
    predicados: list[PredicadoM4] | tuple[PredicadoM4, ...],
    *,
    qualquer_ied: bool = False,
) -> CondicaoCadastravel:
    """Monta regra M1 simples ou condição composta a partir dos predicados."""
    if not isinstance(identificador, str) or not identificador.strip():
        raise ValueError("Informe um identificador para a condição")
    if not isinstance(nome, str) or not nome.strip():
        raise ValueError("Informe um nome para a condição")
    if not isinstance(predicados, (list, tuple)) or not 1 <= len(predicados) <= 4:
        raise ValueError("Adicione de um a quatro predicados")
    if any(not isinstance(item, PredicadoM4) for item in predicados):
        raise TypeError("Todos os itens precisam ser predicados válidos")
    if len(predicados) == 1 and predicados[0].origem_modulo == 1:
        predicado = predicados[0]
        condicao = Condicao(
            identificador,
            predicado.operador,
            predicado.valor_esperado,
        )
        return RegraNumericaM1(
            condicao=condicao,
            campo=predicado.campo,
            fase=predicado.fase or "",
            modalidade=predicado.modalidade or "",
            unidade=predicado.unidade or "",
            id_ied=None if qualquer_ied else predicado.id_ied,
            nome=nome,
        )
    if qualquer_ied:
        raise ValueError("A opção 'qualquer IED' só vale para uma regra M1 simples")
    return CondicaoComposta(identificador, nome, tuple(predicados))


class DialogoCondicao:
    """Formulário para montar e cadastrar condições com até quatro predicados."""

    def __init__(
        self,
        pai: tk.Misc,
        cadastrar: Callable[[CondicaoCadastravel], None],
    ) -> None:
        self._cadastrar = cadastrar
        self._predicados: list[PredicadoM4] = []
        self.janela = tk.Toplevel(pai)
        self.janela.title("Nova condição — Módulo 4")
        self.janela.geometry("760x650")
        self.janela.minsize(700, 600)
        self.janela.transient(pai)
        self.janela.grab_set()

        self._id = tk.StringVar()
        self._nome = tk.StringVar()
        self._modulo = tk.StringVar(value="M1")
        self._ied = tk.StringVar(value="7")
        self._campo = tk.StringVar(value="corrente")
        self._fase = tk.StringVar(value="A")
        self._modalidade = tk.StringVar(value="RMS")
        self._unidade = tk.StringVar(value="A")
        self._funcao = tk.StringVar(value="50")
        self._operador = tk.StringVar(value=">")
        self._valor = tk.StringVar(value="300")
        self._qualquer_ied = tk.BooleanVar(value=False)

        self._construir_formulario()
        self._atualizar_campos()

    def _construir_formulario(self) -> None:
        corpo = ttk.Frame(self.janela, padding=18)
        corpo.pack(fill="both", expand=True)
        corpo.columnconfigure(1, weight=1)
        corpo.columnconfigure(3, weight=1)

        ttk.Label(corpo, text="Identificador").grid(row=0, column=0, sticky="w", padx=(0, 8), pady=5)
        ttk.Entry(corpo, textvariable=self._id, width=20).grid(row=0, column=1, sticky="ew", pady=5)
        ttk.Label(corpo, text="Nome da condição").grid(row=0, column=2, sticky="w", padx=(16, 8), pady=5)
        ttk.Entry(corpo, textvariable=self._nome, width=32).grid(row=0, column=3, sticky="ew", pady=5)

        ttk.Separator(corpo).grid(row=1, column=0, columnspan=4, sticky="ew", pady=12)
        ttk.Label(corpo, text="Origem").grid(row=2, column=0, sticky="w", padx=(0, 8), pady=5)
        self._combo_modulo = ttk.Combobox(
            corpo, textvariable=self._modulo, values=("M1", "M2", "M3"),
            state="readonly", width=14,
        )
        self._combo_modulo.grid(row=2, column=1, sticky="w", pady=5)
        self._combo_modulo.bind("<<ComboboxSelected>>", lambda _evento: self._atualizar_campos())
        ttk.Label(corpo, text="ID do IED/MU").grid(row=2, column=2, sticky="w", padx=(16, 8), pady=5)
        ttk.Entry(corpo, textvariable=self._ied, width=16).grid(row=2, column=3, sticky="w", pady=5)

        ttk.Label(corpo, text="Campo").grid(row=3, column=0, sticky="w", padx=(0, 8), pady=5)
        self._combo_campo = ttk.Combobox(corpo, textvariable=self._campo, state="readonly", width=17)
        self._combo_campo.grid(row=3, column=1, sticky="w", pady=5)
        self._combo_campo.bind("<<ComboboxSelected>>", lambda _evento: self._atualizar_unidade())
        ttk.Label(corpo, text="Operador").grid(row=3, column=2, sticky="w", padx=(16, 8), pady=5)
        self._combo_operador = ttk.Combobox(
            corpo, textvariable=self._operador, values=("<", "=", ">"),
            state="readonly", width=8,
        )
        self._combo_operador.grid(row=3, column=3, sticky="w", pady=5)

        ttk.Label(corpo, text="Valor esperado").grid(row=4, column=0, sticky="w", padx=(0, 8), pady=5)
        self._combo_valor = ttk.Combobox(corpo, textvariable=self._valor, width=18)
        self._combo_valor.grid(row=4, column=1, sticky="w", pady=5)
        ttk.Label(corpo, text="Fase M1").grid(row=4, column=2, sticky="w", padx=(16, 8), pady=5)
        self._combo_fase = ttk.Combobox(
            corpo, textvariable=self._fase, values=("A", "B", "C", "N"),
            state="readonly", width=8,
        )
        self._combo_fase.grid(row=4, column=3, sticky="w", pady=5)

        ttk.Label(corpo, text="Modalidade M1").grid(row=5, column=0, sticky="w", padx=(0, 8), pady=5)
        self._combo_modalidade = ttk.Combobox(
            corpo, textvariable=self._modalidade, values=("RMS", "instantanea"),
            state="readonly", width=17,
        )
        self._combo_modalidade.grid(row=5, column=1, sticky="w", pady=5)
        ttk.Label(corpo, text="Unidade M1").grid(row=5, column=2, sticky="w", padx=(16, 8), pady=5)
        self._combo_unidade = ttk.Combobox(
            corpo, textvariable=self._unidade, state="readonly", width=10
        )
        self._combo_unidade.grid(row=5, column=3, sticky="w", pady=5)

        ttk.Label(corpo, text="Função M2").grid(row=6, column=0, sticky="w", padx=(0, 8), pady=5)
        self._combo_funcao = ttk.Combobox(
            corpo, textvariable=self._funcao, values=("50", "51", "27"),
            state="readonly", width=17,
        )
        self._combo_funcao.grid(row=6, column=1, sticky="w", pady=5)
        ttk.Checkbutton(
            corpo,
            text="Aplicar uma regra M1 a qualquer MU",
            variable=self._qualquer_ied,
        ).grid(row=6, column=2, columnspan=2, sticky="w", padx=(16, 0), pady=5)

        ttk.Button(corpo, text="Adicionar predicado", command=self._adicionar_predicado).grid(
            row=7, column=0, columnspan=4, sticky="ew", pady=(12, 6)
        )
        self._lista = tk.Listbox(corpo, height=6, activestyle="dotbox")
        self._lista.grid(row=8, column=0, columnspan=3, sticky="nsew", pady=5)
        ttk.Button(corpo, text="Remover selecionado", command=self._remover_predicado).grid(
            row=8, column=3, sticky="new", padx=(12, 0), pady=5
        )
        corpo.rowconfigure(8, weight=1)
        ttk.Label(
            corpo,
            text="Predicados são combinados com E. O protótipo aceita de 1 a 4.",
            foreground="#4b5563",
        ).grid(row=9, column=0, columnspan=4, sticky="w", pady=(5, 12))
        ttk.Button(corpo, text="Cadastrar condição", command=self._finalizar).grid(
            row=10, column=0, columnspan=4, sticky="ew", ipady=5
        )

    def _atualizar_campos(self) -> None:
        modulo = self._modulo.get()
        if modulo == "M1":
            self._combo_campo.configure(values=("corrente", "tensao"), state="readonly")
            self._combo_operador.configure(values=("<", "=", ">"), state="readonly")
            self._combo_valor.configure(values=(), state="normal")
            self._combo_fase.configure(state="readonly")
            self._combo_modalidade.configure(state="readonly")
            self._combo_unidade.configure(state="readonly")
            self._combo_funcao.configure(state="disabled")
            if self._campo.get() not in {"corrente", "tensao"}:
                self._campo.set("corrente")
            self._atualizar_unidade()
        elif modulo == "M2":
            self._campo.set("estado")
            self._combo_campo.configure(values=("estado",), state="disabled")
            self._operador.set("=")
            self._combo_operador.configure(values=("=",), state="disabled")
            self._valor.set("trip")
            self._combo_valor.configure(values=("normal", "trip", "indisponivel"), state="readonly")
            self._combo_fase.configure(state="disabled")
            self._combo_modalidade.configure(state="disabled")
            self._combo_unidade.configure(state="disabled")
            self._combo_funcao.configure(state="readonly")
        else:
            self._campo.set("monitorada")
            self._combo_campo.configure(values=("monitorada",), state="disabled")
            self._operador.set("=")
            self._combo_operador.configure(values=("=",), state="disabled")
            self._valor.set("True")
            self._combo_valor.configure(values=("True", "False"), state="readonly")
            self._combo_fase.configure(state="disabled")
            self._combo_modalidade.configure(state="disabled")
            self._combo_unidade.configure(state="disabled")
            self._combo_funcao.configure(state="disabled")

    def _atualizar_unidade(self) -> None:
        if self._modulo.get() != "M1":
            return
        unidade = "A" if self._campo.get() == "corrente" else "V"
        self._unidade.set(unidade)
        self._combo_unidade.configure(values=(unidade,), state="readonly")

    def _adicionar_predicado(self) -> None:
        if len(self._predicados) >= 4:
            messagebox.showerror("Limite de predicados", "Uma condição pode ter no máximo quatro predicados.", parent=self.janela)
            return
        try:
            predicado = construir_predicado(
                modulo=self._modulo.get(),
                id_ied=self._ied.get(),
                campo=self._campo.get(),
                operador=self._operador.get(),
                valor=self._valor.get(),
                fase=self._fase.get(),
                modalidade=self._modalidade.get(),
                unidade=self._unidade.get(),
                funcao=self._funcao.get(),
            )
        except (TypeError, ValueError) as erro:
            messagebox.showerror("Predicado inválido", str(erro), parent=self.janela)
            return
        self._predicados.append(predicado)
        self._lista.insert("end", self._descrever_predicado(predicado))

    def _remover_predicado(self) -> None:
        selecionados = self._lista.curselection()
        if not selecionados:
            return
        indice = selecionados[0]
        self._lista.delete(indice)
        del self._predicados[indice]

    def _finalizar(self) -> None:
        try:
            condicao = construir_condicao(
                self._id.get(),
                self._nome.get(),
                self._predicados,
                qualquer_ied=self._qualquer_ied.get(),
            )
            self._cadastrar(condicao)
        except (TypeError, ValueError) as erro:
            messagebox.showerror("Não foi possível cadastrar", str(erro), parent=self.janela)
            return
        self.janela.destroy()

    @staticmethod
    def _descrever_predicado(predicado: PredicadoM4) -> str:
        alvo = f"MU {predicado.id_ied}"
        if predicado.origem_modulo == 1:
            return (
                f"M1/{alvo}: {predicado.campo} fase {predicado.fase} "
                f"{predicado.modalidade} {predicado.operador} "
                f"{predicado.valor_esperado:g} {predicado.unidade}"
            )
        return f"M{predicado.origem_modulo}/{alvo}: {predicado.campo} = {predicado.valor_esperado}"


class AplicacaoM4:
    """Janela principal com cadastro, estado de condições e transporte UDP."""

    def __init__(
        self,
        raiz: tk.Tk,
        repositorio: RepositorioCondicoes | None = None,
    ) -> None:
        self.raiz = raiz
        self.processador = ProcessadorM4()
        self._repositorio = repositorio or RepositorioCondicoes()
        self._condicoes: dict[str, CondicaoCadastravel] = {}
        self._persistencia_disponivel = True
        self._receptor: ReceptorUdp | None = None
        self._transporte: TransporteUdp | None = None
        self._publicador: PublicadorPeriodico | None = None
        self._campos_rede: list[ttk.Widget] = []
        self._fechando = False
        self._after_atualizacao: str | None = None

        self.raiz.title("Módulo 4 — Monitoramento de condições")
        self.raiz.geometry("1160x680")
        self.raiz.minsize(980, 600)
        self._configurar_estilo()
        self._construir_janela()
        self._carregar_condicoes_salvas()
        self.raiz.protocol("WM_DELETE_WINDOW", self._fechar)
        self._atualizar_tabela()

    def _configurar_estilo(self) -> None:
        estilo = ttk.Style(self.raiz)
        if "vista" in estilo.theme_names():
            estilo.theme_use("vista")
        estilo.configure("Titulo.TLabel", font=("Segoe UI", 18, "bold"), foreground="#123047")
        estilo.configure("Subtitulo.TLabel", font=("Segoe UI", 10), foreground="#516274")
        estilo.configure("Status.TLabel", font=("Segoe UI", 9), foreground="#334155")
        estilo.configure("Treeview", rowheight=30, font=("Segoe UI", 10))
        estilo.configure("Treeview.Heading", font=("Segoe UI", 10, "bold"))

    def _construir_janela(self) -> None:
        base = ttk.Frame(self.raiz, padding=(22, 18))
        base.pack(fill="both", expand=True)
        base.columnconfigure(0, weight=1)

        ttk.Label(base, text="Módulo 4", style="Titulo.TLabel").grid(row=0, column=0, sticky="w")
        ttk.Label(
            base,
            text="Cadastro de condições, avaliação de dados e publicação de resultados",
            style="Subtitulo.TLabel",
        ).grid(row=1, column=0, sticky="w", pady=(2, 14))

        self._construir_rede(base)
        self._status = tk.StringVar(value="Rede parada. Cadastre condições ou configure a comunicação.")
        self._barra_status = ttk.Label(
            base,
            textvariable=self._status,
            style="Status.TLabel",
            anchor="w",
            wraplength=1080,
        )
        self._barra_status.grid(row=3, column=0, sticky="ew", pady=(8, 0))

        acoes = ttk.Frame(base)
        acoes.grid(row=4, column=0, sticky="ew", pady=(12, 8))
        acoes.columnconfigure(0, weight=1)
        ttk.Label(acoes, text="Condições cadastradas", font=("Segoe UI", 12, "bold")).grid(
            row=0, column=0, sticky="w"
        )
        self._botao_excluir = ttk.Button(
            acoes,
            text="Excluir selecionada",
            command=self._excluir_condicao,
            state="disabled",
        )
        self._botao_excluir.grid(row=0, column=1, sticky="e", padx=(0, 8))
        ttk.Button(acoes, text="＋ Nova condição", command=self._abrir_dialogo).grid(
            row=0, column=2, sticky="e"
        )

        tabela_frame = ttk.Frame(base)
        tabela_frame.grid(row=5, column=0, sticky="nsew")
        base.rowconfigure(5, weight=1)
        tabela_frame.columnconfigure(0, weight=1)
        tabela_frame.rowconfigure(0, weight=1)
        colunas = ("nome", "alvos", "estado", "total", "janela")
        self._tabela = ttk.Treeview(tabela_frame, columns=colunas, show="headings", height=12)
        self._tabela.bind("<<TreeviewSelect>>", self._atualizar_estado_botao_excluir)
        for coluna, titulo, largura in (
            ("nome", "Condição / expressão", 390),
            ("alvos", "IEDs", 150),
            ("estado", "Estado atual", 170),
            ("total", "Ocorrências", 120),
            ("janela", "Janela", 100),
        ):
            self._tabela.heading(coluna, text=titulo)
            self._tabela.column(coluna, width=largura, minwidth=80, anchor="w")
        self._tabela.grid(row=0, column=0, sticky="nsew")
        barra = ttk.Scrollbar(tabela_frame, orient="vertical", command=self._tabela.yview)
        barra.grid(row=0, column=1, sticky="ns")
        self._tabela.configure(yscrollcommand=barra.set)

    def _construir_rede(self, pai: ttk.Frame) -> None:
        quadro = ttk.LabelFrame(pai, text="Comunicação UDP (endereços provisórios; confirme com o grupo)", padding=12)
        quadro.grid(row=2, column=0, sticky="ew")
        for coluna in (1, 3, 5, 7):
            quadro.columnconfigure(coluna, weight=1)

        campos = (
            ("Escuta em", "0.0.0.0", 18),
            ("Porta M1/M2/M3", "12345", 10),
            ("Destino M3", "127.0.0.1", 18),
            ("Porta M3", "12346", 10),
            ("Período (ms)", "500", 10),
        )
        self._vars_rede: list[tk.StringVar] = []
        for indice, (rotulo, inicial, largura) in enumerate(campos):
            coluna = indice * 2
            variavel = tk.StringVar(value=inicial)
            entrada = ttk.Entry(quadro, textvariable=variavel, width=largura)
            ttk.Label(quadro, text=rotulo).grid(row=0, column=coluna, sticky="w", padx=(0, 6))
            entrada.grid(row=0, column=coluna + 1, sticky="ew", padx=(0, 14))
            self._vars_rede.append(variavel)
            self._campos_rede.append(entrada)

        botoes = ttk.Frame(quadro)
        botoes.grid(row=1, column=0, columnspan=10, sticky="ew", pady=(12, 0))
        self._botao_iniciar = ttk.Button(botoes, text="Iniciar comunicação", command=self._iniciar_rede)
        self._botao_iniciar.pack(side="left")
        self._botao_parar = ttk.Button(
            botoes, text="Parar comunicação", command=self._parar_rede, state="disabled"
        )
        self._botao_parar.pack(side="left", padx=(8, 0))

    def _abrir_dialogo(self) -> None:
        DialogoCondicao(self.raiz, self._cadastrar_condicao)

    def _cadastrar_condicao(self, condicao: CondicaoCadastravel) -> None:
        if isinstance(condicao, RegraNumericaM1):
            self.processador.cadastrar_regra(condicao)
        else:
            self.processador.cadastrar_condicao(condicao)
        self._condicoes[condicao.identificador] = condicao
        self._salvar_condicoes_ou_avisar("A condição foi cadastrada, mas não pôde ser salva")
        self._atualizar_tabela()

    def _carregar_condicoes_salvas(self) -> None:
        try:
            condicoes = self._repositorio.carregar()
        except (ErroArquivoCondicoes, OSError) as erro:
            self._persistencia_disponivel = False
            messagebox.showerror(
                "Não foi possível restaurar as condições",
                f"O arquivo salvo foi preservado. As condições não foram carregadas.\n\n{erro}",
                parent=self.raiz,
            )
            return

        try:
            for condicao in condicoes:
                if isinstance(condicao, RegraNumericaM1):
                    self.processador.cadastrar_regra(condicao)
                else:
                    self.processador.cadastrar_condicao(condicao)
                self._condicoes[condicao.identificador] = condicao
        except (TypeError, ValueError, RuntimeError) as erro:
            self._persistencia_disponivel = False
            messagebox.showerror(
                "Não foi possível restaurar as condições",
                f"O arquivo salvo foi preservado.\n\n{erro}",
                parent=self.raiz,
            )

    def _salvar_condicoes_ou_avisar(self, mensagem: str) -> bool:
        if not self._persistencia_disponivel:
            messagebox.showwarning(
                "Alteração não salva",
                f"{mensagem}. O arquivo salvo contém um problema e foi preservado; "
                "a alteração vale apenas até fechar o programa.",
                parent=self.raiz,
            )
            return False
        try:
            self._repositorio.salvar(self._condicoes.values())
        except (OSError, TypeError, ValueError) as erro:
            messagebox.showwarning(
                "Alteração não salva",
                f"{mensagem}. Ela continua ativa nesta execução, mas não será restaurada ao reabrir.\n\n{erro}",
                parent=self.raiz,
            )
            return False
        return True

    def _atualizar_estado_botao_excluir(self, _evento: tk.Event[tk.Misc] | None = None) -> None:
        estado = "normal" if self._tabela.selection() else "disabled"
        self._botao_excluir.configure(state=estado)

    def _excluir_condicao(self) -> None:
        selecionados = self._tabela.selection()
        if not selecionados:
            return
        identificador = selecionados[0]
        condicao = self._condicoes.get(identificador)
        if condicao is None:
            return
        if not messagebox.askyesno(
            "Excluir condição",
            f"Excluir {identificador} — {condicao.nome}?\n\n"
            "A definição e os contadores serão removidos.",
            parent=self.raiz,
        ):
            return

        restantes = [
            item for chave, item in self._condicoes.items() if chave != identificador
        ]
        if self._persistencia_disponivel:
            try:
                self._repositorio.salvar(restantes)
            except (OSError, TypeError, ValueError) as erro:
                messagebox.showerror(
                    "Não foi possível excluir",
                    f"A condição foi mantida porque não foi possível atualizar o arquivo salvo.\n\n{erro}",
                    parent=self.raiz,
                )
                return

        erro_thread: str | None = None
        try:
            removida = self.processador.remover_condicao(identificador)
        except RuntimeError as erro:
            removida = identificador not in self.processador.snapshots()
            if removida:
                erro_thread = str(erro)
            else:
                if self._persistencia_disponivel:
                    self._salvar_condicoes_ou_avisar("Não foi possível restaurar o arquivo após a falha")
                messagebox.showerror("Não foi possível excluir", str(erro), parent=self.raiz)
                return
        if not removida:
            if self._persistencia_disponivel:
                self._salvar_condicoes_ou_avisar("Não foi possível restaurar o arquivo após a falha")
            return

        self._condicoes.pop(identificador, None)
        self._atualizar_tabela()
        if erro_thread:
            messagebox.showwarning(
                "Condição excluída",
                f"A condição foi removida, mas houve um problema ao encerrar sua thread.\n\n{erro_thread}",
                parent=self.raiz,
            )
        elif not self._persistencia_disponivel:
            messagebox.showwarning(
                "Condição excluída apenas nesta execução",
                "O arquivo salvo contém um problema e foi preservado. A lista salva não foi alterada.",
                parent=self.raiz,
            )

    def _iniciar_rede(self) -> None:
        if self._receptor is not None:
            return
        escuta, porta_entrada, destino, porta_saida, periodo = (
            variavel.get().strip() for variavel in self._vars_rede
        )
        transporte: TransporteUdp | None = None
        receptor: ReceptorUdp | None = None
        try:
            transporte = TransporteUdp(destino, int(porta_saida))
            receptor = ReceptorUdp(escuta, int(porta_entrada), self.processador.processar_datagrama)
            receptor.iniciar()
            montador = MontadorRelatorioM4(self.processador, periodo_ms=int(periodo))
            publicador = PublicadorPeriodico(montador, transporte)
            publicador.iniciar()
        except (OSError, TypeError, ValueError, RuntimeError) as erro:
            if receptor is not None:
                receptor.encerrar()
            if transporte is not None:
                transporte.fechar()
            messagebox.showerror("Não foi possível iniciar", str(erro), parent=self.raiz)
            return

        self._transporte = transporte
        self._receptor = receptor
        self._publicador = publicador
        self._configurar_campos_rede("disabled")
        self._botao_iniciar.configure(state="disabled")
        self._botao_parar.configure(state="normal")

    def _parar_rede(self) -> None:
        publicador, receptor, transporte = self._publicador, self._receptor, self._transporte
        self._publicador = None
        self._receptor = None
        self._transporte = None
        falhas: list[str] = []
        for recurso, parar in (
            (publicador, lambda item: item.encerrar()),
            (receptor, lambda item: item.encerrar()),
            (transporte, lambda item: item.fechar()),
        ):
            if recurso is not None:
                try:
                    parar(recurso)
                except Exception as erro:
                    falhas.append(str(erro))
        self._configurar_campos_rede("normal")
        self._botao_iniciar.configure(state="normal")
        self._botao_parar.configure(state="disabled")
        if falhas:
            messagebox.showerror("Erro ao parar comunicação", "\n".join(falhas), parent=self.raiz)

    def _configurar_campos_rede(self, estado: str) -> None:
        for campo in self._campos_rede:
            campo.configure(state=estado)

    def _atualizar_tabela(self) -> None:
        if self._fechando:
            return
        try:
            selecao = self._tabela.selection()
            snapshots = self.processador.snapshots()
            for item in self._tabela.get_children():
                self._tabela.delete(item)
            for identificador, snapshot in snapshots.items():
                if isinstance(snapshot, SnapshotRegraNumerica):
                    nome = snapshot.nome or snapshot.expressao
                    alvos = ", ".join(sorted(snapshot.estado_por_ied)) or "aguardando dados"
                    estados = [
                        f"{alvo}: {self._texto_estado(estado)}"
                        for alvo, estado in sorted(snapshot.estado_por_ied.items())
                    ]
                elif isinstance(snapshot, SnapshotCondicao):
                    nome = snapshot.nome
                    alvos = ", ".join(f"MU-{ied}" for ied in sorted(snapshot.por_ied_total))
                    estados = [self._texto_estado(snapshot.situacao)]
                else:
                    continue
                self._tabela.insert(
                    "",
                    "end",
                    iid=identificador,
                    values=(
                        f"{identificador} — {nome}",
                        alvos or "aguardando dados",
                        "; ".join(estados) or "indeterminada",
                        snapshot.total,
                        snapshot.janela,
                    ),
                )
            for identificador in selecao:
                if self._tabela.exists(identificador):
                    self._tabela.selection_add(identificador)
            self._atualizar_estado_botao_excluir()
        except tk.TclError:
            return
        self._atualizar_status()
        if self._after_atualizacao is None:
            self._after_atualizacao = self.raiz.after(
                250, self._atualizar_tabela_agendada
            )

    def _atualizar_tabela_agendada(self) -> None:
        self._after_atualizacao = None
        self._atualizar_tabela()

    def _atualizar_status(self) -> None:
        if self._receptor is None or self._publicador is None:
            self._status.set("Rede parada. O cadastro e a avaliação local continuam disponíveis.")
            return
        endereco = self._receptor.endereco
        entrada = f"{endereco[0]}:{endereco[1]}" if endereco else "inicializando"
        texto = (
            f"UDP ativo em {entrada} | recebidos: {self._receptor.recebidos} "
            f"(processados: {self._receptor.processados}, erros: {self._receptor.falhas}) "
            f"| relatórios enviados: {self._publicador.publicacoes} "
            f"(falhas: {self._publicador.falhas})"
        )
        if self._publicador.erro:
            texto += f" | último erro: {self._publicador.erro}"
        if self._receptor.erro:
            erro_recepcao = self._receptor.erro
            if len(erro_recepcao) > 100:
                erro_recepcao = erro_recepcao[:97] + "..."
            texto += f" | último erro RX: {erro_recepcao}"
        self._status.set(texto)

    @staticmethod
    def _texto_estado(estado: bool | None) -> str:
        if estado is True:
            return "atendida"
        if estado is False:
            return "não atendida"
        return "indeterminada"

    def _fechar(self) -> None:
        self._fechando = True
        if self._after_atualizacao is not None:
            try:
                self.raiz.after_cancel(self._after_atualizacao)
            except tk.TclError:
                pass
            self._after_atualizacao = None
        try:
            self._parar_rede()
        finally:
            try:
                self.processador.encerrar()
            finally:
                self.raiz.destroy()


def main() -> None:
    raiz = tk.Tk()
    AplicacaoM4(raiz)
    raiz.mainloop()


if __name__ == "__main__":
    main()

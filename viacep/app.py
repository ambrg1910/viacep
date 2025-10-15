
# validador_enderecos_v2.py
"""
Validador de Endereços v2 (PRO)
- BrasilAPI primeiro com limite, fallback ViaCEP
- Retries com backoff + jitter
- Cache persistente (SQLite) + cache em memória por sessão
- Config externa (config.json) e settings do usuário salvos
- GUI Tkinter com TreeView, cores por status, pausa/resume/stop
- Relatório exportável (CSV) e salvar Excel final
- Logs detalhados
Requisitos:
  Python 3.10+
  pip install pandas aiohttp certifi openpyxl
Uso:
  python validador_enderecos_v2.py
"""

import asyncio
import aiohttp
import certifi
import ssl
import sqlite3
import json
import logging
import re
import threading
import time
import random
from pathlib import Path
from datetime import datetime
import pandas as pd
import tkinter as tk
from tkinter import ttk, filedialog, messagebox
from tkinter.scrolledtext import ScrolledText

# -------------------------
# CONFIG & PATHS
# -------------------------
APP = "ValidadorEnderecosV2"
HOME = Path.home()
CONFIG_FILE = Path.cwd() / "config.json"
USER_SETTINGS = HOME / f".{APP}_settings.json"
CACHE_DB = HOME / f".{APP}_cache.db"
LOG_FILE = Path.cwd() / f"{APP}.log"

DEFAULT_CONFIG = {
    "global_workers": 12,
    "brasilapi_limit": 4,
    "retries": 3,
    "backoff_base": 1.0,
    "save_temp_every": 200,
    "brasilapi_first": True,
    "fallback_order": ["brasilapi", "viacep"],
    "viacep_url": "https://viacep.com.br/ws/{cep}/json/",
    "brasilapi_url": "https://brasilapi.com.br/api/cep/v2/{cep}",
    "user_agent": f"{APP}/1.0"
}

# -------------------------
# LOGGING
# -------------------------
logger = logging.getLogger(APP)
logger.setLevel(logging.DEBUG)
fh = logging.FileHandler(LOG_FILE, encoding="utf-8")
fh.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(message)s"))
logger.addHandler(fh)
ch = logging.StreamHandler()
ch.setLevel(logging.INFO)
ch.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(message)s"))
logger.addHandler(ch)

# -------------------------
# UTIL: config load/save
# -------------------------
def load_config():
    if CONFIG_FILE.exists():
        try:
            cfg = json.loads(CONFIG_FILE.read_text(encoding="utf-8"))
            # merge defaults
            merged = dict(DEFAULT_CONFIG)
            merged.update(cfg)
            return merged
        except Exception as e:
            logger.warning(f"Erro lendo config.json: {e} — usando defaults.")
            return dict(DEFAULT_CONFIG)
    else:
        # write defaults for user to tweak next to exe
        try:
            CONFIG_FILE.write_text(json.dumps(DEFAULT_CONFIG, indent=2, ensure_ascii=False), encoding="utf-8")
            logger.info(f"Arquivo config.json criado em {CONFIG_FILE}. Edite se desejar.")
        except Exception:
            pass
        return dict(DEFAULT_CONFIG)

CONFIG = load_config()

def load_user_settings():
    if USER_SETTINGS.exists():
        try:
            return json.loads(USER_SETTINGS.read_text(encoding="utf-8"))
        except Exception:
            return {}
    return {}

def save_user_settings(d):
    try:
        USER_SETTINGS.write_text(json.dumps(d, indent=2, ensure_ascii=False), encoding="utf-8")
    except Exception as e:
        logger.debug(f"Erro ao salvar settings: {e}")

USER_SETTINGS_DATA = load_user_settings()

# -------------------------
# UTIL: CEP helpers
# -------------------------
CEP_RE = re.compile(r"^\d{8}$")

def only_digits(s):
    if s is None:
        return ""
    return re.sub(r"\D", "", str(s))

def cep_to_digits(raw):
    d = only_digits(raw)
    if len(d) < 8:
        d = d.zfill(8)
    return d

def cep_display(digits):
    if len(digits) == 8:
        return f"{digits[:5]}-{digits[5:]}"
    return digits

def is_valid_cep_digits(d):
    return bool(CEP_RE.match(d))

# -------------------------
# Cache SQLite (simple)
# -------------------------
class SimpleCache:
    def __init__(self, path: Path):
        self.path = path
        self.conn = sqlite3.connect(str(self.path), check_same_thread=False)
        self._init()
        # in-memory index for session hits
        self.mem = {}

    def _init(self):
        cur = self.conn.cursor()
        cur.execute("""
        CREATE TABLE IF NOT EXISTS cache (
            cep TEXT PRIMARY KEY,
            payload TEXT,
            updated_at TIMESTAMP
        );
        """)
        self.conn.commit()

    def get(self, cep_digits):
        # check memory first
        if cep_digits in self.mem:
            return self.mem[cep_digits]
        cur = self.conn.cursor()
        cur.execute("SELECT payload FROM cache WHERE cep = ?", (cep_digits,))
        row = cur.fetchone()
        if not row:
            return None
        try:
            payload = json.loads(row[0])
            # store in mem for session
            self.mem[cep_digits] = payload
            return payload
        except Exception:
            return None

    def set(self, cep_digits, payload):
        s = json.dumps(payload, ensure_ascii=False)
        cur = self.conn.cursor()
        cur.execute("REPLACE INTO cache(cep, payload, updated_at) VALUES (?, ?, ?)",
                    (cep_digits, s, datetime.utcnow()))
        self.conn.commit()
        self.mem[cep_digits] = payload

    def close(self):
        try:
            self.conn.close()
        except Exception:
            pass

# -------------------------
# HTTP helpers with retries/backoff/jitter
# -------------------------
async def fetch_json(session: aiohttp.ClientSession, url: str, retries:int, backoff_base:float, headers:dict):
    last_err = None
    for attempt in range(1, retries+1):
        try:
            async with session.get(url, headers=headers) as resp:
                status = resp.status
                txt = await resp.text()
                if status == 200:
                    try:
                        return json.loads(txt), None
                    except Exception:
                        return None, "JSON_ERROR"
                # Retry on 429 or 5xx
                if status == 429 or 500 <= status < 600:
                    last_err = f"HTTP{status}"
                    wait = backoff_base * (2 ** (attempt-1)) + random.random()
                    logger.debug(f"Status {status} from {url}, attempt {attempt}, sleeping {wait:.1f}s")
                    await asyncio.sleep(wait)
                    continue
                # other client error -> don't retry
                return None, f"HTTP{status}"
        except asyncio.CancelledError:
            raise
        except Exception as e:
            last_err = str(e)
            wait = backoff_base * (2 ** (attempt-1)) + random.random()
            logger.debug(f"Exception fetching {url}: {e} attempt {attempt}, sleeping {wait:.1f}s")
            await asyncio.sleep(wait)
    return None, last_err or "FAILED"

async def fetch_brasilapi(session, cep_d):
    u = CONFIG.get("brasilapi_url").format(cep=cep_d)
    data, err = await fetch_json(session, u, CONFIG.get("retries"), CONFIG.get("backoff_base"), headers={"User-Agent": CONFIG.get("user_agent")})
    if data:
        # BrasilAPI v2 returns keys street, neighborhood, city, state
        return {
            "logradouro": data.get("street") or "",
            "bairro": data.get("neighborhood") or "",
            "cidade": data.get("city") or "",
            "estado": data.get("state") or ""
        }, None
    return None, err

async def fetch_viacep(session, cep_d):
    u = CONFIG.get("viacep_url").format(cep=cep_d)
    data, err = await fetch_json(session, u, CONFIG.get("retries"), CONFIG.get("backoff_base"), headers={"User-Agent": CONFIG.get("user_agent")})
    if data:
        if data.get("erro"):
            return None, "NotFound"
        return {
            "logradouro": data.get("logradouro") or "",
            "bairro": data.get("bairro") or "",
            "cidade": data.get("localidade") or "",
            "estado": data.get("uf") or ""
        }, None
    return None, err

# -------------------------
# Processor (async workers + brasilapi semaphore)
# -------------------------
class Processor:
    def __init__(self, df: pd.DataFrame, gui_handle, cache_path: Path, workers:int, brasil_limit:int):
        self.df = df
        self.gui = gui_handle
        self.cache = SimpleCache(cache_path)
        self.workers = max(1, int(workers))
        self.brasil_limit = max(1, int(brasil_limit))
        self.pause = threading.Event()  # when set -> paused
        self.stop = threading.Event()
        self.stats = {
            "processed": 0,
            "invalid": 0,
            "cache_hits": 0,
            "found": 0,
            "not_found": 0,
            "errors_brasil": 0,
            "errors_viacep": 0
        }
        self.start_time = None

    def toggle_pause(self):
        if self.pause.is_set():
            self.pause.clear()
        else:
            self.pause.set()

    def request_stop(self):
        self.stop.set()

    async def run(self):
        self.start_time = time.time()
        sslctx = ssl.create_default_context(cafile=certifi.where())
        connector = aiohttp.TCPConnector(ssl=sslctx, limit=0)
        timeout = aiohttp.ClientTimeout(total=25)
        headers = {"User-Agent": CONFIG.get("user_agent")}
        brasil_sem = asyncio.Semaphore(self.brasil_limit)

        async with aiohttp.ClientSession(connector=connector, timeout=timeout) as session:
            q = asyncio.Queue()
            n = len(self.df)
            for i in range(n):
                q.put_nowait(i)
            workers = [asyncio.create_task(self.worker(q, session, brasil_sem, headers)) for _ in range(self.workers)]
            await q.join()
            for w in workers:
                w.cancel()

    async def worker(self, q: asyncio.Queue, session: aiohttp.ClientSession, brasil_sem: asyncio.Semaphore, headers: dict):
        while True:
            try:
                idx = await q.get()
            except asyncio.CancelledError:
                break
            if self.stop.is_set():
                q.task_done()
                break
            # pause loop
            while self.pause.is_set():
                await asyncio.sleep(0.2)
            raw = self.df.at[idx, "CEP"]
            cep_d = cep_to_digits(raw)

            if not is_valid_cep_digits(cep_d):
                self.stats["invalid"] += 1
                self._fill_invalid(idx, cep_d)
                q.task_done()
                continue

            # check cache
            cached = self.cache.get(cep_d)
            if cached:
                self.stats["cache_hits"] += 1
                self._apply_result(idx, cep_d, cached, from_cache=True)
                q.task_done()
                continue

            result = None
            status_brasil = "Erro"
            status_viacep = "Erro"

            # BrasilAPI first (if configured)
            if "brasilapi" in CONFIG.get("fallback_order"):
                try:
                    async with brasil_sem:
                        data, err = await fetch_brasilapi(session, cep_d)
                except Exception as e:
                    data, err = None, str(e)
                if data:
                    result = data
                    status_brasil = "Sucesso"
                else:
                    status_brasil = f"Erro"
                    self.stats["errors_brasil"] += 1

            # if not result, try viacep
            if result is None and "viacep" in CONFIG.get("fallback_order"):
                try:
                    data_v, err_v = await fetch_viacep(session, cep_d)
                except Exception as e:
                    data_v, err_v = None, str(e)
                if data_v:
                    result = data_v
                    status_viacep = "Sucesso"
                else:
                    status_viacep = "Erro"
                    self.stats["errors_viacep"] += 1

            # if result still None -> mark not found
            if result:
                self.stats["found"] += 1
            else:
                self.stats["not_found"] += 1
                result = {"logradouro": "ENDEREÇO NÃO LOCALIZADO", "bairro": "-", "cidade": "-", "estado": "-"}

            payload = {
                "logradouro": result.get("logradouro", "-"),
                "bairro": result.get("bairro", "-"),
                "cidade": result.get("cidade", "-"),
                "estado": result.get("estado", "-"),
                "status_brasilapi": status_brasil,
                "status_viacep": status_viacep
            }
            try:
                self.cache.set(cep_d, payload)
            except Exception as e:
                logger.debug(f"Erro ao setar cache {cep_d}: {e}")

            self._apply_result(idx, cep_d, payload, from_cache=False)
            q.task_done()

    def _fill_invalid(self, idx, cep_d):
        self.df.at[idx, "NUMERO"] = "-"
        self.df.at[idx, "LOGRADOURO"] = "INVÁLIDO"
        self.df.at[idx, "BAIRRO"] = "INVÁLIDO"
        self.df.at[idx, "CIDADE"] = "INVÁLIDO"
        self.df.at[idx, "ESTADO"] = "INVÁLIDO"
        self.df.at[idx, "STATUS_BRASILAPI"] = "Erro"
        self.df.at[idx, "STATUS_VIACEP"] = "Erro"
        self.stats["processed"] += 1
        # schedule GUI
        self.gui.schedule_row_update(idx, self.df.loc[idx].to_dict(), highlight="invalid")
        self.gui.schedule_progress(self.stats["processed"], len(self.df))

    def _apply_result(self, idx, cep_d, payload, from_cache=False):
        self.df.at[idx, "NUMERO"] = "-"
        self.df.at[idx, "LOGRADOURO"] = payload.get("logradouro") or "-"
        self.df.at[idx, "BAIRRO"] = payload.get("bairro") or "-"
        self.df.at[idx, "CIDADE"] = payload.get("cidade") or "-"
        self.df.at[idx, "ESTADO"] = payload.get("estado") or "-"
        self.df.at[idx, "STATUS_BRASILAPI"] = payload.get("status_brasilapi", "Erro")
        self.df.at[idx, "STATUS_VIACEP"] = payload.get("status_viacep", "Erro")
        self.stats["processed"] += 1
        tag = None
        if payload.get("status_brasilapi") == "Sucesso" or payload.get("status_viacep") == "Sucesso":
            tag = "ok"
        else:
            tag = "partial" if payload.get("logradouro") != "ENDEREÇO NÃO LOCALIZADO" else "error"
        # schedule UI update
        self.gui.schedule_row_update(idx, self.df.loc[idx].to_dict(), tag)
        self.gui.schedule_progress(self.stats["processed"], len(self.df))

    def summary(self):
        elapsed = time.time() - self.start_time if self.start_time else 0.001
        speed = self.stats["processed"] / elapsed * 60.0
        summ = dict(self.stats)
        summ["elapsed_s"] = elapsed
        summ["speed_lpm"] = speed
        return summ

    def close(self):
        self.cache.close()

# -------------------------
# GUI
# -------------------------
class AppGUI:
    def __init__(self, root):
        self.root = root
        self.root.title("Validador de Endereços V2 — Profissional")
        self.root.geometry("1100x680")
        self.df = None
        self.filepath = None
        self.processor = None
        self.thread = None
        self.tree_items = []
        self._build()

    def _build(self):
        top = ttk.Frame(self.root, padding=8)
        top.pack(fill="x")
        self.lbl_file = ttk.Label(top, text="Arquivo: (nenhum selecionado)")
        self.lbl_file.pack(side="left")
        ttk.Button(top, text="📂 Abrir Planilha", command=self.open_file).pack(side="right", padx=4)
        ttk.Button(top, text="⚙ Avançado", command=self.open_advanced).pack(side="right", padx=4)

        mid = ttk.Frame(self.root, padding=8)
        mid.pack(fill="both", expand=True)

        cols = ["PROPOSTA", "CEP", "NUMERO", "LOGRADOURO", "BAIRRO", "CIDADE", "ESTADO", "STATUS_BRASILAPI", "STATUS_VIACEP"]
        self.tree = ttk.Treeview(mid, columns=cols, show="headings", height=20)
        for c in cols:
            self.tree.heading(c, text=c)
            self.tree.column(c, width=120, anchor="center")
        self.tree.pack(side="left", fill="both", expand=True)

        # tags color
        self.tree.tag_configure("ok", background="#dff0d8")       # green-ish
        self.tree.tag_configure("partial", background="#fff2cc")  # yellow-ish
        self.tree.tag_configure("error", background="#f8d7da")    # red-ish
        self.tree.tag_configure("invalid", background="#f2dede")  # darker red

        scrollbar = ttk.Scrollbar(mid, orient="vertical", command=self.tree.yview)
        scrollbar.pack(side="left", fill="y")
        self.tree.configure(yscrollcommand=scrollbar.set)

        # controls
        ctrl = ttk.Frame(self.root, padding=8)
        ctrl.pack(fill="x")
        self.btn_start = ttk.Button(ctrl, text="▶ Iniciar", command=self.start, state="disabled")
        self.btn_start.pack(side="left", padx=6)
        self.btn_pause = ttk.Button(ctrl, text="⏸ Pausar", command=self.pause, state="disabled")
        self.btn_pause.pack(side="left", padx=6)
        self.btn_stop = ttk.Button(ctrl, text="⏹ Parar", command=self.stop, state="disabled")
        self.btn_stop.pack(side="left", padx=6)
        self.btn_save = ttk.Button(ctrl, text="💾 Salvar resultado", command=self.save, state="disabled")
        self.btn_save.pack(side="right", padx=6)
        self.btn_report = ttk.Button(ctrl, text="📊 Exportar relatório", command=self.export_report, state="disabled")
        self.btn_report.pack(side="right", padx=6)

        # progress
        prog = ttk.Frame(self.root, padding=8)
        prog.pack(fill="x")
        self.progress = ttk.Progressbar(prog, length=600)
        self.progress.pack(side="left", fill="x", expand=True, padx=6)
        self.lbl_progress = ttk.Label(prog, text="Progresso: 0/0 (0%)")
        self.lbl_progress.pack(side="right", padx=6)

        # status log
        self.status = ScrolledText(self.root, height=8, font=("TkDefaultFont", 11))
        self.status.pack(fill="both", padx=8, pady=6, expand=False)
        self.log("Bem-vindo! Abra a planilha com colunas PROPOSTA e CEP.")

    def log(self, txt):
        ts = datetime.now().strftime("%H:%M:%S")
        self.status.insert("end", f"[{ts}] {txt}\n")
        self.status.see("end")
        logger.info(txt)

    def open_file(self):
        path = filedialog.askopenfilename(filetypes=[("Excel", "*.xlsx;*.xls"), ("CSV", "*.csv")])
        if not path:
            return
        try:
            if path.lower().endswith(".csv"):
                df = pd.read_csv(path, dtype=str, keep_default_na=False)
            else:
                df = pd.read_excel(path, dtype=str, engine="openpyxl")
        except Exception as e:
            messagebox.showerror("Erro", f"Não foi possível abrir arquivo: {e}")
            self.log(f"Erro abrindo arquivo: {e}")
            return

        df.columns = [str(c).strip().upper() for c in df.columns]
        if "PROPOSTA" not in df.columns or "CEP" not in df.columns:
            messagebox.showerror("Arquivo inválido", "A planilha precisa ter colunas PROPOSTA e CEP (nomes).")
            return
        # ensure columns exist
        for col in ["NUMERO", "LOGRADOURO", "BAIRRO", "CIDADE", "ESTADO", "STATUS_BRASILAPI", "STATUS_VIACEP"]:
            if col not in df.columns:
                df[col] = ""
        self.df = df.reset_index(drop=True)
        self.filepath = Path(path)
        self.lbl_file.config(text=f"Arquivo: {self.filepath.name}")
        self.populate_tree()
        self.btn_start.config(state="normal")
        self.btn_save.config(state="disabled")
        self.btn_report.config(state="disabled")
        self.log(f"Planilha carregada: {self.filepath} ({len(self.df)} linhas)")

    def populate_tree(self):
        self.tree.delete(*self.tree.get_children())
        self.tree_items = []
        for idx, row in self.df.iterrows():
            vals = [row.get("PROPOSTA",""), row.get("CEP",""), row.get("NUMERO",""),
                    row.get("LOGRADOURO",""), row.get("BAIRRO",""), row.get("CIDADE",""),
                    row.get("ESTADO",""), row.get("STATUS_BRASILAPI",""), row.get("STATUS_VIACEP","")]
            it = self.tree.insert("", "end", values=vals)
            self.tree_items.append(it)

    def start(self):
        if self.df is None:
            messagebox.showwarning("Aviso", "Abra um arquivo antes de iniciar.")
            return
        self.btn_start.config(state="disabled")
        self.btn_pause.config(state="normal")
        self.btn_stop.config(state="normal")
        self.btn_save.config(state="disabled")
        self.btn_report.config(state="disabled")
        # create processor
        workers = USER_SETTINGS_DATA.get("global_workers", CONFIG.get("global_workers"))
        brasil_limit = USER_SETTINGS_DATA.get("brasilapi_limit", CONFIG.get("brasilapi_limit"))
        self.processor = Processor(self.df, self, CACHE_DB, workers, brasil_limit)
        # run in thread
        self.thread = threading.Thread(target=self._run_processor, daemon=True)
        self.thread.start()
        self.log("Processamento iniciado.")

    def _run_processor(self):
        try:
            asyncio.run(self.processor.run())
        except Exception as e:
            logger.exception("Processor crashed")
            self.log(f"Erro no processamento: {e}")
        finally:
            self.root.after(0, self._processing_done)

    def _processing_done(self):
        self.log("Processamento finalizado.")
        self.btn_start.config(state="normal")
        self.btn_pause.config(state="disabled")
        self.btn_stop.config(state="disabled")
        self.btn_save.config(state="normal")
        self.btn_report.config(state="normal")
        s = self.processor.summary()
        self.log(f"Resumo: processadas={s['processed']}, inválidos={s['invalid']}, cache_hits={s['cache_hits']}, "
                 f"encontrados={s['found']}, nao_encontrados={s['not_found']}, tempo={s['elapsed_s']:.1f}s, vel={s['speed_lpm']:.1f} lin/min")
        self.processor.close()

    def pause(self):
        if not self.processor:
            return
        self.processor.toggle_pause()
        if self.processor.pause.is_set():
            self.log("Pausado.")
            self.btn_pause.config(text="⏵ Retomar")
        else:
            self.log("Retomado.")
            self.btn_pause.config(text="⏸ Pausar")

    def stop(self):
        if not self.processor:
            return
        if messagebox.askyesno("Confirmar", "Deseja interromper o processamento?"):
            self.processor.request_stop()
            self.log("Solicitado stop. O processo irá encerrar quando possível.")

    def schedule_row_update(self, idx, row_dict, tag=None):
        self.root.after(0, self._apply_row_update, idx, row_dict, tag)

    def _apply_row_update(self, idx, row_dict, tag):
        if idx < 0 or idx >= len(self.tree_items):
            return
        it = self.tree_items[idx]
        vals = [
            self.df.at[idx, "PROPOSTA"],
            self.df.at[idx, "CEP"],
            self.df.at[idx, "NUMERO"],
            self.df.at[idx, "LOGRADOURO"],
            self.df.at[idx, "BAIRRO"],
            self.df.at[idx, "CIDADE"],
            self.df.at[idx, "ESTADO"],
            self.df.at[idx, "STATUS_BRASILAPI"],
            self.df.at[idx, "STATUS_VIACEP"],
        ]
        self.tree.item(it, values=vals)
        if tag:
            self.tree.item(it, tags=(tag,))

    def schedule_progress(self, processed, total):
        self.root.after(0, self._apply_progress, processed, total)

    def _apply_progress(self, processed, total):
        pct = int(processed / total * 100) if total else 0
        self.progress['value'] = pct
        self.lbl_progress.config(text=f"Progresso: {processed}/{total} ({pct}%)")

    def save(self):
        if self.df is None or self.filepath is None:
            return
        out = filedialog.asksaveasfilename(defaultextension=".xlsx", filetypes=[("Excel", "*.xlsx")],
                                           initialfile=f"{self.filepath.stem}_validado.xlsx")
        if not out:
            return
        try:
            self.df.to_excel(out, index=False, engine="openpyxl")
            self.log(f"Arquivo salvo: {out}")
            messagebox.showinfo("Salvo", f"Arquivo salvo: {out}")
        except Exception as e:
            self.log(f"Erro ao salvar: {e}")
            messagebox.showerror("Erro", f"Erro ao salvar: {e}")

    def export_report(self):
        if not self.processor:
            messagebox.showinfo("Relatório", "Execute o processamento antes de exportar o relatório.")
            return
        summ = self.processor.summary()
        out = filedialog.asksaveasfilename(defaultextension=".csv", filetypes=[("CSV", "*.csv")],
                                           initialfile=f"{self.filepath.stem}_relatorio.csv")
        if not out:
            return
        try:
            rows = []
            for idx in range(len(self.df)):
                rows.append({
                    "PROPOSTA": self.df.at[idx,"PROPOSTA"],
                    "CEP": self.df.at[idx,"CEP"],
                    "LOGRADOURO": self.df.at[idx,"LOGRADOURO"],
                    "BAIRRO": self.df.at[idx,"BAIRRO"],
                    "CIDADE": self.df.at[idx,"CIDADE"],
                    "ESTADO": self.df.at[idx,"ESTADO"],
                    "STATUS_BRASILAPI": self.df.at[idx,"STATUS_BRASILAPI"],
                    "STATUS_VIACEP": self.df.at[idx,"STATUS_VIACEP"]
                })
            pdf = pd.DataFrame(rows)
            pdf.to_csv(out, index=False)
            self.log(f"Relatório exportado: {out}")
            messagebox.showinfo("Exportado", f"Relatório salvo: {out}")
        except Exception as e:
            self.log(f"Erro exportando relatório: {e}")
            messagebox.showerror("Erro", f"Erro exportando relatório: {e}")

    def open_advanced(self):
        win = tk.Toplevel(self.root)
        win.title("Configurações Avançadas")
        win.geometry("420x220")
        ttk.Label(win, text="Workers (global):").pack(pady=6)
        gw = tk.IntVar(value=USER_SETTINGS_DATA.get("global_workers", CONFIG.get("global_workers")))
        e1 = ttk.Entry(win, textvariable=gw)
        e1.pack()
        ttk.Label(win, text="Limite BrasilAPI (concorrentes):").pack(pady=6)
        bl = tk.IntVar(value=USER_SETTINGS_DATA.get("brasilapi_limit", CONFIG.get("brasilapi_limit")))
        e2 = ttk.Entry(win, textvariable=bl)
        e2.pack()
        def apply_conf():
            try:
                g = int(gw.get())
                b = int(bl.get())
                if g < 1 or b < 1:
                    raise ValueError()
            except Exception:
                messagebox.showerror("Erro", "Informe valores válidos (>=1).")
                return
            USER_SETTINGS_DATA["global_workers"] = g
            USER_SETTINGS_DATA["brasilapi_limit"] = b
            save_user_settings(USER_SETTINGS_DATA)
            messagebox.showinfo("OK", "Configurações salvas (serão aplicadas no próximo processamento).")
            win.destroy()
        ttk.Button(win, text="Aplicar", command=apply_conf).pack(pady=12)

# -------------------------
# ENTRYPOINT
# -------------------------
def main():
    root = tk.Tk()
    app = AppGUI(root)
    root.mainloop()

if __name__ == "__main__":
    main()
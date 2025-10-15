
import streamlit as st
import pandas as pd
import asyncio
import aiohttp
import certifi
import ssl
import json
import re
import sqlite3
from pathlib import Path
from datetime import datetime
import time
import random
import nest_asyncio
nest_asyncio.apply()

# Função para exibir cards de resumo
def resumo_cards(stats):
        st.markdown("""
        <style>
        .card-container {display: flex; gap: 1.5em; justify-content: center; margin-bottom: 1.5em;}
        .card {background: #222; border-radius: 12px; padding: 1.2em 2em; color: #fff; min-width: 120px; box-shadow: 0 2px 8px #0002; text-align: center;}
        .card-title {font-size: 1.1em; color: #aaa; margin-bottom: 0.2em;}
        .card-value {font-size: 2.1em; font-weight: bold;}
        .ok {color: #28a745;}
        .inv {color: #ffc107;}
        .err {color: #dc3545;}
        .cache {color: #17a2b8;}
        </style>
        <div class="card-container">
            <div class="card"><div class="card-title">Processadas</div><div class="card-value">{}</div></div>
            <div class="card"><div class="card-title">Inválidos</div><div class="card-value inv">{}</div></div>
            <div class="card"><div class="card-title">Cache</div><div class="card-value cache">{}</div></div>
            <div class="card"><div class="card-title">Encontrados</div><div class="card-value ok">{}</div></div>
            <div class="card"><div class="card-title">Não encontrados</div><div class="card-value err">{}</div></div>
        </div>
        """.format(
                stats.get('processed',0),
                stats.get('invalid',0),
                stats.get('cache_hits',0),
                stats.get('found',0),
                stats.get('not_found',0)
        ), unsafe_allow_html=True)



# --- Utilitários e funções adaptadas do app.py ---
import logging

APP = "ValidadorEnderecosV2"
CONFIG_FILE = Path.cwd() / "config.json"
DEFAULT_CONFIG = {
    "global_workers": 30,
    "brasilapi_limit": 15,
    "retries": 3,
    "backoff_base": 1.0,
    "save_temp_every": 200,
    "brasilapi_first": True,
    "fallback_order": ["brasilapi", "viacep"],
    "viacep_url": "https://viacep.com.br/ws/{cep}/json/",
    "brasilapi_url": "https://brasilapi.com.br/api/cep/v2/{cep}",
    "user_agent": f"{APP}/1.0"
}

def load_config():
    if CONFIG_FILE.exists():
        try:
            cfg = json.loads(CONFIG_FILE.read_text(encoding="utf-8"))
            merged = dict(DEFAULT_CONFIG)
            merged.update(cfg)
            return merged
        except Exception:
            return dict(DEFAULT_CONFIG)
    else:
        return dict(DEFAULT_CONFIG)

CONFIG = load_config()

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
def is_valid_cep_digits(d):
    return bool(CEP_RE.match(d))

class SimpleCache:
    def __init__(self, path: Path):
        self.path = path
        self.conn = sqlite3.connect(str(self.path), check_same_thread=False)
        self._init()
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
        if cep_digits in self.mem:
            return self.mem[cep_digits]
        cur = self.conn.cursor()
        cur.execute("SELECT payload FROM cache WHERE cep = ?", (cep_digits,))
        row = cur.fetchone()
        if not row:
            return None
        try:
            payload = json.loads(row[0])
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
                if status == 429 or 500 <= status < 600:
                    last_err = f"HTTP{status}"
                    wait = backoff_base * (2 ** (attempt-1)) + random.random()
                    await asyncio.sleep(wait)
                    continue
                return None, f"HTTP{status}"
        except asyncio.CancelledError:
            raise
        except Exception as e:
            last_err = str(e)
            wait = backoff_base * (2 ** (attempt-1)) + random.random()
            await asyncio.sleep(wait)
    return None, last_err or "FAILED"

async def fetch_brasilapi(session, cep_d):
    u = CONFIG.get("brasilapi_url").format(cep=cep_d)
    data, err = await fetch_json(session, u, CONFIG.get("retries"), CONFIG.get("backoff_base"), headers={"User-Agent": CONFIG.get("user_agent")})
    if data:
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

async def process_dataframe(df, cache_path, workers=8, brasil_limit=3, progress_callback=None):
    sslctx = ssl.create_default_context(cafile=certifi.where())
    connector = aiohttp.TCPConnector(ssl=sslctx, limit=0)
    timeout = aiohttp.ClientTimeout(total=25)
    headers = {"User-Agent": CONFIG.get("user_agent")}
    brasil_sem = asyncio.Semaphore(brasil_limit)
    cache = SimpleCache(cache_path)
    n = len(df)
    stats = {"processed": 0, "invalid": 0, "cache_hits": 0, "found": 0, "not_found": 0, "errors_brasil": 0, "errors_viacep": 0}
    async with aiohttp.ClientSession(connector=connector, timeout=timeout) as session:
        for idx in range(n):
            raw = df.at[idx, "CEP"]
            cep_d = cep_to_digits(raw)
            if not is_valid_cep_digits(cep_d):
                df.at[idx, "NUMERO"] = "-"
                df.at[idx, "LOGRADOURO"] = "INVÁLIDO"
                df.at[idx, "BAIRRO"] = "INVÁLIDO"
                df.at[idx, "CIDADE"] = "INVÁLIDO"
                df.at[idx, "ESTADO"] = "INVÁLIDO"
                df.at[idx, "STATUS_BRASILAPI"] = "Erro"
                df.at[idx, "STATUS_VIACEP"] = "Erro"
                stats["invalid"] += 1
            else:
                cached = cache.get(cep_d)
                if cached:
                    df.at[idx, "NUMERO"] = "-"
                    df.at[idx, "LOGRADOURO"] = cached.get("logradouro") or "-"
                    df.at[idx, "BAIRRO"] = cached.get("bairro") or "-"
                    df.at[idx, "CIDADE"] = cached.get("cidade") or "-"
                    df.at[idx, "ESTADO"] = cached.get("estado") or "-"
                    df.at[idx, "STATUS_BRASILAPI"] = cached.get("status_brasilapi", "Erro")
                    df.at[idx, "STATUS_VIACEP"] = cached.get("status_viacep", "Erro")
                    stats["cache_hits"] += 1
                else:
                    result = None
                    status_brasil = "Erro"
                    status_viacep = "Erro"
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
                            status_brasil = "Erro"
                            stats["errors_brasil"] += 1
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
                            stats["errors_viacep"] += 1
                    if result:
                        stats["found"] += 1
                    else:
                        stats["not_found"] += 1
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
                        cache.set(cep_d, payload)
                    except Exception:
                        pass
                    df.at[idx, "NUMERO"] = "-"
                    df.at[idx, "LOGRADOURO"] = payload.get("logradouro") or "-"
                    df.at[idx, "BAIRRO"] = payload.get("bairro") or "-"
                    df.at[idx, "CIDADE"] = payload.get("cidade") or "-"
                    df.at[idx, "ESTADO"] = payload.get("estado") or "-"
                    df.at[idx, "STATUS_BRASILAPI"] = payload.get("status_brasilapi", "Erro")
                    df.at[idx, "STATUS_VIACEP"] = payload.get("status_viacep", "Erro")
            stats["processed"] += 1
            if progress_callback:
                progress_callback(stats["processed"], n)
    cache.close()
    return df, stats


st.set_page_config(page_title="Validador de Endereços", layout="centered", page_icon="📦")

st.markdown("""
<style>
.main .block-container {
    max-width: 900px;
    padding-top: 2rem;
}
.stButton>button {
    background-color: #0072C6;
    color: white;
    font-weight: bold;
    border-radius: 6px;
    padding: 0.6em 1.5em;
    font-size: 1.1em;
}
.stButton>button:hover {
    background-color: #005fa3;
}
.stDownloadButton>button {
    background-color: #28a745;
    color: white;
    font-weight: bold;
    border-radius: 6px;
    padding: 0.6em 1.5em;
    font-size: 1.1em;
}
.stDownloadButton>button:hover {
    background-color: #218838;
}
.stProgress > div > div > div > div {
    background-color: #0072C6;
}
</style>
""", unsafe_allow_html=True)

st.image("https://img.icons8.com/color/96/000000/address--v2.png", width=80)
st.title("Validador de Endereços V2 - Web")
st.markdown("""
<span style='font-size:1.2em;'>Valide milhares de endereços automaticamente, com busca em múltiplas fontes e exportação profissional.</span>
""", unsafe_allow_html=True)

st.markdown("""
<ul style='font-size:1.1em;'>
  <li>Faça upload de uma planilha <b>Excel</b> ou <b>CSV</b> com as colunas <b>PROPOSTA</b> e <b>CEP</b>.</li>
  <li>O resultado pode ser baixado em CSV ao final.</li>
  <li>Exemplo de cabeçalho: <code>PROPOSTA,CEP</code></li>
</ul>
""", unsafe_allow_html=True)

exemplo = "PROPOSTA,CEP\n12345,01001000\n67890,01310930"
st.download_button("📥 Baixar exemplo CSV", exemplo, file_name="exemplo.csv", mime="text/csv")

uploaded_file = st.file_uploader("Escolha um arquivo Excel ou CSV", type=["xlsx", "xls", "csv"])

if uploaded_file:
    if uploaded_file.name.lower().endswith(".csv"):
        df = pd.read_csv(uploaded_file, dtype=str, keep_default_na=False)
    else:
        df = pd.read_excel(uploaded_file, dtype=str, engine="openpyxl")
    df.columns = [str(c).strip().upper() for c in df.columns]
    if "PROPOSTA" not in df.columns or "CEP" not in df.columns:
        st.error("❌ A planilha precisa ter colunas PROPOSTA e CEP.")
    else:
        st.success(f"✅ Arquivo carregado: {uploaded_file.name} ({len(df)} linhas)")
        st.dataframe(df.head(20), use_container_width=True, hide_index=True)
        st.markdown("<br>", unsafe_allow_html=True)
        # Botão para iniciar processamento
        if st.button("🚀 Iniciar Validação"):
            st.info("⏳ Processamento em andamento... Aguarde.")
            for col in ["NUMERO", "LOGRADOURO", "BAIRRO", "CIDADE", "ESTADO", "STATUS_BRASILAPI", "STATUS_VIACEP"]:
                if col not in df.columns:
                    df[col] = ""
            progress_bar = st.progress(0)
            status_text = st.empty()
            status_cep = st.empty()
            resumo_placeholder = st.empty()
            def progress_callback(processed, total):
                pct = int(processed / total * 100) if total else 0
                progress_bar.progress(pct)
                status_text.markdown(f"<b>Progresso:</b> {processed}/{total} ({pct}%)", unsafe_allow_html=True)
                if processed <= len(df):
                    row = df.iloc[processed-1] if processed > 0 else None
                    if row is not None:
                        status_cep.markdown(f"<span style='color:#0072C6;font-weight:bold;'>Validando CEP:</span> <code>{row['CEP']}</code> <span style='color:#aaa;'>(Proposta: {row['PROPOSTA']})</span>", unsafe_allow_html=True)
            loop = asyncio.get_event_loop()
            df_result, stats = loop.run_until_complete(
                process_dataframe(df, Path(".streamlit_cache.db"), workers=CONFIG["global_workers"], brasil_limit=CONFIG["brasilapi_limit"], progress_callback=progress_callback)
            )
            progress_bar.progress(100)
            status_text.markdown("<b>Progresso:</b> 100%", unsafe_allow_html=True)
            status_cep.markdown("<span style='color:#28a745;font-weight:bold;'>Processamento concluído!</span>", unsafe_allow_html=True)
            st.balloons()
            resumo_placeholder.empty()
            resumo_cards(stats)
            st.success(f"✅ Processamento finalizado! <br> <b>Processadas:</b> {stats['processed']} &nbsp; <b>Inválidos:</b> {stats['invalid']} &nbsp; <b>Cache:</b> {stats['cache_hits']} &nbsp; <b>Encontrados:</b> {stats['found']} &nbsp; <b>Não encontrados:</b> {stats['not_found']}", icon="✅", unsafe_allow_html=True)
            st.dataframe(df_result.head(20), use_container_width=True, hide_index=True)
            csv = df_result.to_csv(index=False).encode('utf-8')
            st.download_button(
                label="⬇️ Baixar resultado CSV",
                data=csv,
                file_name=f"resultado_validado.csv",
                mime="text/csv"
            )
            st.markdown("<hr style='margin:2em 0;'>", unsafe_allow_html=True)
            st.markdown("<div style='text-align:center;color:#888;font-size:1em;'>Dúvidas ou sugestões? <a href='mailto:suporte@seudominio.com' style='color:#0072C6;'>Fale com o suporte</a></div>", unsafe_allow_html=True)

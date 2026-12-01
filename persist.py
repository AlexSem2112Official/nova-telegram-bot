import asyncio
import gzip
import hashlib
import json
import logging
import os
import sqlite3
import tempfile
import time

from cryptography.fernet import InvalidToken

log = logging.getLogger("persist")
API = "https://api.github.com"
DB_PREFIX = "nova-"
VAULT_PREFIX = "vault-"
KEEP_DB = 5
KEEP_VAULT = 20

SCHEMAS = {
    "users": "CREATE TABLE IF NOT EXISTS users(user_id INTEGER PRIMARY KEY, provider TEXT, model TEXT, mode TEXT, temperature REAL, sys TEXT)",
    "keys": "CREATE TABLE IF NOT EXISTS keys(user_id INTEGER, provider TEXT, key_enc TEXT, PRIMARY KEY(user_id, provider))",
    "custom_providers": "CREATE TABLE IF NOT EXISTS custom_providers(user_id INTEGER, name TEXT, base_url TEXT, model TEXT, PRIMARY KEY(user_id, name))",
    "memory": "CREATE TABLE IF NOT EXISTS memory(id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER, text TEXT)",
    "skills": "CREATE TABLE IF NOT EXISTS skills(id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER, name TEXT, text TEXT)",
    "favorites": "CREATE TABLE IF NOT EXISTS favorites(id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER, text TEXT, created REAL)",
}
VAULT_COLUMNS = {
    "users": ["user_id", "provider", "model", "mode", "temperature", "sys"],
    "keys": ["user_id", "provider", "key_enc"],
    "custom_providers": ["user_id", "name", "base_url", "model"],
    "memory": ["id", "user_id", "text"],
    "skills": ["id", "user_id", "name", "text"],
    "favorites": ["id", "user_id", "text", "created"],
}


class Backup:
    def __init__(self, db_path, fernet, session):
        self.db_path, self.f, self.session = db_path, fernet, session
        self.token = os.getenv("BACKUP_GITHUB_TOKEN", "").strip()
        self.repo = os.getenv("BACKUP_REPO", "").strip()
        self.interval = max(60, int(os.getenv("BACKUP_INTERVAL", "300")))
        self.vault_every = max(2, int(os.getenv("VAULT_INTERVAL", "5")))
        self.enabled = bool(self.token and self.repo)
        self.state = "unknown"
        self.last_hash = None
        self.last_vault = None

    def _h(self, accept="application/vnd.github+json"):
        return {"Authorization": f"Bearer {self.token}", "Accept": accept,
                "User-Agent": "nova-bot", "X-GitHub-Api-Version": "2022-11-28"}

    async def _release_id(self, create):
        async with self.session.get(f"{API}/repos/{self.repo}/releases/tags/backup", headers=self._h()) as r:
            if r.status == 200:
                return (await r.json())["id"], True
            if r.status != 404:
                return None, False
        if not create:
            return None, True
        body = {"tag_name": "backup", "name": "NOVA backup", "prerelease": True,
                "body": "Зашифрованные копии базы бота. Не удаляйте."}
        async with self.session.post(f"{API}/repos/{self.repo}/releases", json=body, headers=self._h()) as r:
            if r.status == 201:
                return (await r.json())["id"], True
            return None, False

    async def _assets(self, rid):
        async with self.session.get(f"{API}/repos/{self.repo}/releases/{rid}/assets?per_page=100",
                                    headers=self._h()) as r:
            if r.status != 200:
                raise RuntimeError(f"assets: HTTP {r.status}")
            return await r.json()

    async def _download(self, asset_id):
        url = f"{API}/repos/{self.repo}/releases/assets/{asset_id}"
        async with self.session.get(url, headers=self._h("application/octet-stream"), allow_redirects=False) as r:
            if r.status in (301, 302, 303, 307):
                async with self.session.get(r.headers["Location"]) as r2:
                    if r2.status != 200:
                        raise RuntimeError(f"download: HTTP {r2.status}")
                    return await r2.read()
            if r.status != 200:
                raise RuntimeError(f"download: HTTP {r.status}")
            return await r.read()

    async def _newest(self, assets, prefix):
        names = sorted([a for a in assets if a["name"].startswith(prefix)], key=lambda a: a["name"], reverse=True)
        for a in names:
            blob = await self._download(a["id"])
            try:
                return gzip.decompress(self.f.decrypt(blob))
            except (InvalidToken, OSError, EOFError):
                log.error("копию %s не удалось расшифровать (другой ENCRYPTION_KEY?), беру предыдущую", a["name"])
        return None

    @staticmethod
    def _canonical(data):
        return json.dumps(data, ensure_ascii=False, sort_keys=True).encode()

    def _apply_vault(self, data):
        con = sqlite3.connect(self.db_path)
        try:
            for ddl in SCHEMAS.values():
                con.execute(ddl)
            for table, cols in VAULT_COLUMNS.items():
                rows = (data.get("tables") or {}).get(table)
                if rows is None:
                    continue
                marks = ",".join("?" * len(cols))
                if table == "users":
                    sets = ",".join(f"{c}=excluded.{c}" for c in cols[1:])
                    sql = f"INSERT INTO users({','.join(cols)}) VALUES({marks}) ON CONFLICT(user_id) DO UPDATE SET {sets}"
                else:
                    con.execute(f"DELETE FROM {table}")
                    sql = f"INSERT INTO {table}({','.join(cols)}) VALUES({marks})"
                for r in rows:
                    con.execute(sql, [r.get(c) for c in cols])
            con.commit()
        finally:
            con.close()

    def _vault_read(self):
        if not os.path.exists(self.db_path):
            return None
        con = sqlite3.connect(f"file:{self.db_path}?mode=ro", uri=True)
        try:
            tables = {}
            for table, cols in VAULT_COLUMNS.items():
                try:
                    rows = [dict(zip(cols, r)) for r in con.execute(f"SELECT {','.join(cols)} FROM {table} ORDER BY rowid")]
                except sqlite3.OperationalError:
                    continue
                tables[table] = sorted(rows, key=lambda r: json.dumps(r, sort_keys=True, ensure_ascii=False))
            return {"v": 1, "tables": tables}
        finally:
            con.close()

    async def restore(self):
        if not self.enabled:
            self.state = "ok"
            return False
        for attempt in range(4):
            try:
                rid, reachable = await self._release_id(False)
                if not reachable:
                    raise RuntimeError("GitHub недоступен или токен не принят")
                db_raw = vault_raw = None
                if rid:
                    assets = await self._assets(rid)
                    if not os.path.exists(self.db_path):
                        db_raw = await self._newest(assets, DB_PREFIX)
                    vault_raw = await self._newest(assets, VAULT_PREFIX)
                break
            except Exception as e:
                log.warning("restore: попытка %d не удалась: %s", attempt + 1, e)
                await asyncio.sleep(3 * (attempt + 1))
        else:
            self.state = "error"
            log.error("копии не прочитаны: выгрузка отключена, пока не получится восстановить (данные не перезапишутся)")
            return False
        restored = False
        if db_raw:
            tmp = self.db_path + ".restore"
            with open(tmp, "wb") as fh:
                fh.write(db_raw)
            os.replace(tmp, self.db_path)
            self.last_hash = hashlib.sha256(db_raw).hexdigest()
            restored = True
        if vault_raw:
            data = json.loads(vault_raw)
            await asyncio.to_thread(self._apply_vault, data)
            self.last_vault = hashlib.sha256(self._canonical(await asyncio.to_thread(self._vault_read))).hexdigest()
        self.state = "ok"
        return restored

    async def _retry_restore(self):
        rid, reachable = await self._release_id(False)
        if not reachable:
            return
        vault_raw = None
        if rid:
            vault_raw = await self._newest(await self._assets(rid), VAULT_PREFIX)
        if vault_raw:
            await asyncio.to_thread(self._apply_vault, json.loads(vault_raw))
            self.last_vault = hashlib.sha256(self._canonical(await asyncio.to_thread(self._vault_read))).hexdigest()
        self.state = "ok"
        log.info("копии снова доступны, выгрузка включена")

    async def _publish(self, prefix, suffix, raw, keep):
        blob = self.f.encrypt(gzip.compress(raw, 6))
        rid, ok = await self._release_id(True)
        if not rid:
            return False
        name = f"{prefix}{int(time.time() * 1000)}{suffix}"
        up = f"https://uploads.github.com/repos/{self.repo}/releases/{rid}/assets?name={name}"
        async with self.session.post(up, data=blob, headers={**self._h(), "Content-Type": "application/octet-stream"}) as r:
            if r.status not in (200, 201):
                log.warning("копия не загружена: HTTP %s", r.status)
                return False
        mine = sorted([a for a in await self._assets(rid) if a["name"].startswith(prefix)],
                      key=lambda a: a["name"], reverse=True)
        for a in mine[keep:]:
            async with self.session.delete(f"{API}/repos/{self.repo}/releases/assets/{a['id']}", headers=self._h()):
                pass
        return True

    def _snapshot(self) -> bytes:
        fd, tmp = tempfile.mkstemp(suffix=".db")
        os.close(fd)
        try:
            src, dst = sqlite3.connect(self.db_path), sqlite3.connect(tmp)
            src.backup(dst)
            dst.close()
            src.close()
            with open(tmp, "rb") as fh:
                return fh.read()
        finally:
            os.remove(tmp)

    async def backup_vault(self, force=False):
        if not self.enabled or self.state != "ok":
            return
        data = await asyncio.to_thread(self._vault_read)
        if data is None:
            return
        raw = self._canonical(data)
        h = hashlib.sha256(raw).hexdigest()
        if h == self.last_vault and not force:
            return
        if self.last_vault is None and not any(data["tables"].values()):
            return
        if await self._publish(VAULT_PREFIX, ".enc", raw, KEEP_VAULT):
            self.last_vault = h
            log.info("хранилище ключей сохранено")

    async def backup(self, force=False):
        if not self.enabled or self.state != "ok" or not os.path.exists(self.db_path):
            return
        if force:
            await self.backup_vault(True)
        raw = await asyncio.to_thread(self._snapshot)
        h = hashlib.sha256(raw).hexdigest()
        if h == self.last_hash and not force:
            return
        if await self._publish(DB_PREFIX, ".db.enc", raw, KEEP_DB):
            self.last_hash = h
            log.info("бэкап БД загружен (%d КБ)", len(raw) // 1024)

    async def loop(self):
        await asyncio.sleep(10)
        ticks = 0
        every = max(1, self.interval // self.vault_every)
        while True:
            try:
                if self.state != "ok":
                    await self._retry_restore()
                else:
                    await self.backup_vault()
                    if ticks % every == 0:
                        await self.backup()
            except Exception:
                log.exception("backup loop")
            ticks += 1
            await asyncio.sleep(self.vault_every)

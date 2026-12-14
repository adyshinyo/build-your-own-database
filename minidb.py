#!/usr/bin/env python3
"""MiniDB — database key-value dari nol, Python 3 standard library saja.

Ide storage engine asli yang dipakai di sini:

1. Write-ahead log (WAL): setiap SET/DEL ditulis dulu ke file log
   (append-only) dan di-fsync SEBELUM diakui berhasil. Kalau proses
   mati mendadak, data yang sudah diakui tidak hilang.
2. Setiap record di WAL berformat: [panjang 4 byte][payload][CRC32 4 byte].
   CRC membuat record yang robek (torn write) atau korup terdeteksi.
3. Index di memori (dict) dibangun ulang dengan memutar ulang (replay)
   snapshot + WAL saat database dibuka.
4. Crash recovery: replay berhenti di record pertama yang tidak valid
   dan file WAL dipotong (truncate) di titik itu; record sebelumnya utuh.
5. Compaction: kunci yang masih hidup ditulis ke file snapshot secara
   atomik (tulis tmp + os.replace), lalu WAL dikosongkan.
6. TTL per kunci: kedaluwarsa dicek malas (lazy) saat GET dan dibersihkan
   saat compaction.

Terinspirasi build-your-own-x. Penulis: Ady Shinyo. Lisensi MIT.
"""

from __future__ import annotations

import json
import os
import struct
import sys
import threading
import time
import zlib
from pathlib import Path

# Format record WAL: header panjang (uint32 BE) + payload JSON + CRC32 (uint32 BE)
_LEN = struct.Struct(">I")
_CRC = struct.Struct(">I")
_MAX_PAYLOAD = 64 * 1024 * 1024  # batas waras: record > 64 MiB dianggap korup


def _encode_record(payload: dict) -> bytes:
    body = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return _LEN.pack(len(body)) + body + _CRC.pack(zlib.crc32(body) & 0xFFFFFFFF)


def _decode_stream(data: bytes):
    """Yield (payload_dict, end_offset) untuk record valid berurutan.

    Berhenti diam-diam di record pertama yang robek/korup; offset akhir
    record valid terakhir dipakai pemanggil untuk truncate.
    """
    offset = 0
    total = len(data)
    while offset < total:
        if total - offset < _LEN.size:
            break  # header robek
        (length,) = _LEN.unpack_from(data, offset)
        if length > _MAX_PAYLOAD:
            break  # panjang tidak masuk akal -> korup
        end = offset + _LEN.size + length + _CRC.size
        if end > total:
            break  # payload/CRC robek (torn write)
        body = data[offset + _LEN.size : offset + _LEN.size + length]
        (crc,) = _CRC.unpack_from(data, offset + _LEN.size + length)
        if zlib.crc32(body) & 0xFFFFFFFF != crc:
            break  # CRC tidak cocok -> korup, berhenti di sini
        try:
            payload = json.loads(body.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            break
        yield payload, end
        offset = end


class MiniDB:
    """Key-value store persisten dengan WAL + snapshot.

    Contoh:
        with MiniDB("data") as db:
            db.set("nama", "Nyo")
            db.set("sesi", "abc", ttl=60)
            print(db.get("nama"))      # "Nyo"
            db.delete("nama")
    """

    def __init__(self, directory: str | os.PathLike):
        self.dir = Path(directory)
        self.dir.mkdir(parents=True, exist_ok=True)
        self.wal_path = self.dir / "wal.log"
        self.snapshot_path = self.dir / "snapshot.db"
        self._lock = threading.RLock()
        # index: key -> (value, expires_at | None)
        self._index: dict[str, tuple[str, float | None]] = {}
        self._closed = False
        self._recover()
        self._wal = open(self.wal_path, "ab")

    # ---------- recovery ----------

    def _recover(self) -> None:
        # 1) snapshot (hasil compaction terakhir), kalau ada
        if self.snapshot_path.exists():
            self._replay(self.snapshot_path.read_bytes())
        # 2) WAL di atasnya; potong ekor yang robek/korup
        if self.wal_path.exists():
            data = self.wal_path.read_bytes()
            good_end = self._replay(data)
            if good_end < len(data):
                # Ada record robek/korup di ekor: buang supaya append
                # berikutnya tidak menempel di belakang sampah.
                with open(self.wal_path, "r+b") as f:
                    f.truncate(good_end)
                    f.flush()
                    os.fsync(f.fileno())

    def _replay(self, data: bytes) -> int:
        """Terapkan record valid ke index; kembalikan offset valid terakhir."""
        good_end = 0
        now = time.time()
        for payload, end in _decode_stream(data):
            good_end = end
            op = payload.get("op")
            key = payload.get("k")
            if op == "set" and isinstance(key, str):
                expires = payload.get("exp")
                if expires is not None and expires <= now:
                    self._index.pop(key, None)  # sudah kedaluwarsa
                else:
                    self._index[key] = (payload.get("v", ""), expires)
            elif op == "del" and isinstance(key, str):
                self._index.pop(key, None)
        return good_end

    # ---------- operasi inti ----------

    def _append_wal(self, payload: dict) -> None:
        """Tulis ke WAL + fsync sebelum operasi diakui (durability)."""
        self._wal.write(_encode_record(payload))
        self._wal.flush()
        os.fsync(self._wal.fileno())

    def _check_open(self) -> None:
        if self._closed:
            raise ValueError("MiniDB sudah ditutup")

    def set(self, key: str, value: str, ttl: float | None = None) -> None:
        """Simpan key=value. ttl dalam detik (None = tanpa kedaluwarsa)."""
        with self._lock:
            self._check_open()
            expires = time.time() + ttl if ttl is not None else None
            self._append_wal({"op": "set", "k": key, "v": value, "exp": expires})
            self._index[key] = (value, expires)

    def get(self, key: str) -> str | None:
        """Ambil value, atau None kalau tidak ada / sudah kedaluwarsa."""
        with self._lock:
            self._check_open()
            item = self._index.get(key)
            if item is None:
                return None
            value, expires = item
            if expires is not None and expires <= time.time():
                # Lazy expiration: buang saat ketahuan kedaluwarsa.
                del self._index[key]
                return None
            return value

    def delete(self, key: str) -> bool:
        """Hapus key. Kembalikan True kalau memang ada yang terhapus."""
        with self._lock:
            self._check_open()
            existed = self.get(key) is not None
            self._append_wal({"op": "del", "k": key})
            self._index.pop(key, None)
            return existed

    def keys(self) -> list[str]:
        """Semua key yang masih hidup (belum kedaluwarsa), terurut."""
        with self._lock:
            self._check_open()
            now = time.time()
            live = []
            for key, (_, expires) in list(self._index.items()):
                if expires is not None and expires <= now:
                    del self._index[key]
                else:
                    live.append(key)
            return sorted(live)

    def __len__(self) -> int:
        return len(self.keys())

    def __contains__(self, key: str) -> bool:
        return self.get(key) is not None

    # ---------- compaction ----------

    def compact(self) -> None:
        """Tulis ulang kunci hidup ke snapshot atomik, lalu kosongkan WAL.

        Urutan aman dari crash:
        1. tulis snapshot.tmp + fsync
        2. os.replace(snapshot.tmp, snapshot.db)  <- atomik
        3. fsync direktori (supaya rename ikut persisten)
        4. baru kosongkan WAL
        Crash di langkah mana pun: data tetap bisa dipulihkan dari
        snapshot lama + WAL, atau snapshot baru + WAL lama (replay
        operasi yang sama dua kali hasilnya sama).
        """
        with self._lock:
            self._check_open()
            now = time.time()
            live = {
                k: v for k, v in self._index.items()
                if v[1] is None or v[1] > now
            }
            self._index = dict(live)
            tmp_path = self.dir / "snapshot.tmp"
            with open(tmp_path, "wb") as f:
                for key in sorted(live):
                    value, expires = live[key]
                    f.write(_encode_record(
                        {"op": "set", "k": key, "v": value, "exp": expires}))
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp_path, self.snapshot_path)
            self._fsync_dir()
            # WAL sudah terwakili snapshot: kosongkan.
            self._wal.close()
            with open(self.wal_path, "wb") as f:
                f.flush()
                os.fsync(f.fileno())
            self._wal = open(self.wal_path, "ab")

    def _fsync_dir(self) -> None:
        try:
            fd = os.open(self.dir, os.O_RDONLY)
        except OSError:
            return
        try:
            os.fsync(fd)
        except OSError:
            pass
        finally:
            os.close(fd)

    # ---------- lifecycle ----------

    def close(self) -> None:
        with self._lock:
            if not self._closed:
                self._wal.flush()
                os.fsync(self._wal.fileno())
                self._wal.close()
                self._closed = True

    def __enter__(self) -> "MiniDB":
        return self

    def __exit__(self, *exc) -> None:
        self.close()


# ---------- REPL gaya Redis ----------

HELP = """Perintah:
  SET kunci nilai [EX detik]   simpan (EX = TTL detik)
  GET kunci                    ambil nilai
  DEL kunci                    hapus
  KEYS                         daftar kunci hidup
  COMPACT                      compaction snapshot + kosongkan WAL
  HELP                         bantuan ini
  EXIT                         keluar"""


def repl(db: MiniDB, instream=None, outstream=None) -> None:
    instream = instream or sys.stdin
    out = outstream or sys.stdout
    interactive = instream is sys.stdin and sys.stdin.isatty()
    if interactive:
        print("MiniDB — ketik HELP untuk bantuan, EXIT untuk keluar.", file=out)
    while True:
        if interactive:
            print("minidb> ", end="", flush=True, file=out)
        line = instream.readline()
        if not line:  # EOF
            break
        parts = line.strip().split()
        if not parts:
            continue
        cmd, args = parts[0].upper(), parts[1:]
        try:
            if cmd == "EXIT" or cmd == "QUIT":
                print("Sampai jumpa!", file=out)
                break
            elif cmd == "HELP":
                print(HELP, file=out)
            elif cmd == "SET" and len(args) >= 2:
                ttl = None
                value_parts = args[1:]
                if len(args) >= 4 and args[-2].upper() == "EX":
                    ttl = float(args[-1])
                    value_parts = args[1:-2]
                db.set(args[0], " ".join(value_parts), ttl=ttl)
                print("OK", file=out)
            elif cmd == "GET" and len(args) == 1:
                value = db.get(args[0])
                print(value if value is not None else "(nil)", file=out)
            elif cmd == "DEL" and len(args) == 1:
                print("(integer) 1" if db.delete(args[0]) else "(integer) 0", file=out)
            elif cmd == "KEYS":
                for i, key in enumerate(db.keys(), 1):
                    print(f"{i}) {key}", file=out)
                if len(db) == 0:
                    print("(kosong)", file=out)
            elif cmd == "COMPACT":
                db.compact()
                print("OK compaction selesai", file=out)
            else:
                print(f"(error) perintah tidak dikenal / argumen salah: {line.strip()}", file=out)
        except (ValueError, OSError) as e:
            print(f"(error) {e}", file=out)


def main(argv: list[str]) -> int:
    if len(argv) != 2 or argv[1] in ("-h", "--help"):
        print("Pakai: python3 minidb.py <direktori-database>")
        print("Contoh: python3 minidb.py data")
        return 0 if len(argv) == 2 else 2
    with MiniDB(argv[1]) as db:
        repl(db)
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))

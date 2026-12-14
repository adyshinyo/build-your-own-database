# Build Your Own Database

Database key-value persisten yang kubangun dari nol dengan Python 3 —
tanpa library database apa pun, hanya standard library. Terinspirasi
[build-your-own-x](https://github.com/codecrafters-io/build-your-own-x):
cara terbaik memahami storage engine adalah membangunnya sendiri.

MiniDB bukan sekadar `dict` yang disimpan ke file. Di dalamnya ada ide
asli yang dipakai database beneran (PostgreSQL, SQLite, Redis, LevelDB):
**write-ahead log**, **CRC checksum**, **crash recovery**, **snapshot
atomik**, **compaction**, dan **TTL**.

## Cara storage engine bekerja di sini

```
            SET nama Nyo
                 │
                 ▼
        ┌─────────────────┐   1. tulis record ke WAL + fsync
        │   wal.log       │      [panjang][payload JSON][CRC32]
        │  (append-only)  │   2. baru update index di memori
        └─────────────────┘   3. baru jawab "OK"
                 │
                 ▼
        ┌─────────────────┐
        │  index (dict)   │   GET dibaca dari sini: O(1)
        │  nama -> Nyo    │
        └─────────────────┘

  Saat dibuka:  snapshot.db ──replay──▶ index ◀──replay── wal.log
  Compaction:   index ──tulis snapshot.tmp──▶ os.replace ──▶ snapshot.db
                lalu wal.log dikosongkan
```

Empat ide kuncinya:

1. **Write-ahead log (WAL).** Setiap `SET`/`DEL` ditulis dulu ke file log
   dan di-`fsync` ke disk *sebelum* operasi diakui berhasil. Urutan ini
   yang membuat data tidak hilang saat proses mati mendadak: yang sudah
   dijawab "OK" pasti sudah ada di disk.
2. **Record ber-CRC.** Setiap record berformat
   `[panjang 4 byte][payload][CRC32 4 byte]`. Kalau listrik mati di
   tengah penulisan (*torn write*), record terakhir akan robek — dan
   CRC membuatnya terdeteksi, bukan diam-diam merusak data.
3. **Crash recovery.** Saat dibuka, MiniDB memutar ulang (*replay*)
   snapshot lalu WAL untuk membangun index. Replay berhenti di record
   pertama yang tidak valid dan WAL dipotong di titik itu; semua record
   sebelumnya utuh, dan database langsung bisa ditulis lagi.
4. **Compaction atomik.** WAL tumbuh terus (nilai lama yang ditimpa tetap
   tercatat). Compaction menulis ulang hanya kunci yang masih hidup ke
   `snapshot.tmp`, meng-`fsync`, lalu `os.replace` ke `snapshot.db`
   (atomik: tidak ada keadaan setengah jadi), baru mengosongkan WAL.
   Crash di langkah mana pun tetap bisa dipulihkan.

Ditambah **TTL** per kunci (kedaluwarsa dicek malas saat `GET` dan
dibersihkan saat compaction) dan **thread-safety** dengan satu lock.

## Demo

```console
$ python3 minidb.py data
MiniDB — ketik HELP untuk bantuan, EXIT untuk keluar.
minidb> SET nama Nyo
OK
minidb> SET kota Sumber Cirebon
OK
minidb> SET sesi abc123 EX 3600
OK
minidb> GET nama
Nyo
minidb> KEYS
1) kota
2) nama
3) sesi
minidb> DEL sesi
(integer) 1
minidb> COMPACT
OK compaction selesai
minidb> EXIT
Sampai jumpa!
```

Tutup, buka lagi — data tetap ada karena di-replay dari snapshot + WAL.
Bahkan kalau ekor WAL dirusak manual (simulasi crash), data sebelumnya
tetap selamat; itu dibuktikan di tes `test_corrupt_tail_recovery`.

## API Python

```python
from minidb import MiniDB

with MiniDB("data") as db:
    db.set("nama", "Nyo")
    db.set("sesi", "abc", ttl=60)   # kedaluwarsa dalam 60 detik
    print(db.get("nama"))           # "Nyo"
    print(db.keys())                # ['nama', 'sesi']
    db.delete("nama")               # True
    db.compact()                    # snapshot + kosongkan WAL
```

| Metode | Keterangan |
|---|---|
| `MiniDB(direktori)` | Buka/buat database; recovery otomatis |
| `set(kunci, nilai, ttl=None)` | Simpan; `ttl` dalam detik |
| `get(kunci)` | Nilai, atau `None` kalau tidak ada/kedaluwarsa |
| `delete(kunci)` | `True` kalau ada yang terhapus |
| `keys()` | Daftar kunci hidup, terurut |
| `compact()` | Snapshot atomik + kosongkan WAL |
| `close()` | Tutup (atau pakai `with`) |

Perintah REPL: `SET kunci nilai [EX detik]`, `GET`, `DEL`, `KEYS`,
`COMPACT`, `HELP`, `EXIT` — gaya Redis.

## Struktur proyek

```
build-your-own-database/
├── minidb.py            # seluruh storage engine + REPL (~300 baris)
├── tests/
│   └── test_minidb.py   # 8 tes: roundtrip, persistensi, crash recovery,
│                        # korupsi CRC, TTL, compaction, unicode, format
├── README.md
└── LICENSE              # MIT
```

Jalankan tes:

```console
$ python3 -m unittest discover -s tests -v
Ran 8 tests in 0.357s — OK
```

## Yang kupelajari

- Durability itu soal **urutan**: log dulu, fsync, baru akui. Membalik
  urutannya adalah bug kehilangan data yang paling klasik.
- Checksum kecil (CRC32) mengubah "data rusak diam-diam" menjadi
  "record robek terdeteksi dan dibuang dengan aman".
- `os.replace` adalah trik atomik paling sederhana dan paling berguna
  di pemrograman sistem: pembaca melihat file lama utuh atau file baru
  utuh, tidak pernah campuran.
- Index di memori + log di disk adalah pola yang sama di balik Redis
  (AOF), SQLite (WAL mode), dan LevelDB/RocksDB (memtable + WAL).

## Roadmap

- [ ] B-tree di disk supaya index tidak harus muat di RAM
- [ ] LSM-tree: memtable → SSTable berjenjang, compaction bertingkat
- [ ] Range scan terurut (`SCAN awalan*`)
- [ ] Transaksi multi-kunci (batch atomik dalam satu record)
- [ ] Replikasi: kirim WAL ke replika (dasar dari Raft)

## Penulis

Ady Shinyo — proyek belajar dari seri build-your-own-x, setelah
[web server](https://github.com/adyshinyo/build-your-own-web-server) dan
[Git mini](https://github.com/adyshinyo/build-your-own-git).
Lisensi MIT.

#!/usr/bin/env python3
"""Tes MiniDB: roundtrip, persistensi, WAL replay, crash recovery,
TTL, compaction, dan korupsi CRC di tengah log."""

import struct
import sys
import tempfile
import time
import unittest
import zlib
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from minidb import MiniDB, _encode_record  # noqa: E402


class MiniDBTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self._tmp.name) / "db"

    def tearDown(self):
        self._tmp.cleanup()

    def test_set_get_delete_roundtrip(self):
        with MiniDB(self.dir) as db:
            self.assertIsNone(db.get("tidak-ada"))
            db.set("nama", "Nyo")
            db.set("kota", "Cirebon")
            self.assertEqual(db.get("nama"), "Nyo")
            self.assertEqual(db.keys(), ["kota", "nama"])
            self.assertIn("nama", db)
            self.assertEqual(len(db), 2)
            self.assertTrue(db.delete("nama"))
            self.assertFalse(db.delete("nama"))
            self.assertIsNone(db.get("nama"))
            # timpa nilai lama
            db.set("kota", "Sumber")
            self.assertEqual(db.get("kota"), "Sumber")

    def test_persistence_across_reopen_wal_replay(self):
        with MiniDB(self.dir) as db:
            db.set("a", "1")
            db.set("b", "2")
            db.delete("a")
            db.set("c", "3")
        # Buka lagi: index dibangun ulang dari replay WAL.
        with MiniDB(self.dir) as db:
            self.assertIsNone(db.get("a"))
            self.assertEqual(db.get("b"), "2")
            self.assertEqual(db.get("c"), "3")
            self.assertEqual(db.keys(), ["b", "c"])

    def test_corrupt_tail_recovery(self):
        with MiniDB(self.dir) as db:
            db.set("penting", "jangan hilang")
            db.set("kedua", "juga aman")
        wal = self.dir / "wal.log"
        good_size = wal.stat().st_size
        # Simulasikan torn write: sampah byte di ekor WAL.
        with open(wal, "ab") as f:
            f.write(b"\x00\x00\x10\x00setengah-record-yang-robek")
        with MiniDB(self.dir) as db:
            self.assertEqual(db.get("penting"), "jangan hilang")
            self.assertEqual(db.get("kedua"), "juga aman")
            # Ekor korup sudah dipotong saat recovery.
            self.assertEqual(wal.stat().st_size, good_size)
            # Dan database masih bisa ditulis normal sesudahnya.
            db.set("sesudah", "crash")
        with MiniDB(self.dir) as db:
            self.assertEqual(db.get("sesudah"), "crash")
            self.assertEqual(db.get("penting"), "jangan hilang")

    def test_crc_corruption_mid_log_stops_replay_safely(self):
        # Bangun WAL manual: record baik, record CRC rusak, record baik.
        self.dir.mkdir(parents=True)
        good1 = _encode_record({"op": "set", "k": "satu", "v": "1", "exp": None})
        bad = bytearray(_encode_record({"op": "set", "k": "dua", "v": "2", "exp": None}))
        bad[-1] ^= 0xFF  # rusak CRC-nya
        good3 = _encode_record({"op": "set", "k": "tiga", "v": "3", "exp": None})
        (self.dir / "wal.log").write_bytes(good1 + bytes(bad) + good3)
        with MiniDB(self.dir) as db:
            # Record sebelum korupsi utuh; replay berhenti aman di korupsi,
            # jadi record sesudahnya tidak ikut diterapkan.
            self.assertEqual(db.get("satu"), "1")
            self.assertIsNone(db.get("dua"))
            self.assertIsNone(db.get("tiga"))
            # WAL dipotong tepat di akhir record valid terakhir.
            self.assertEqual((self.dir / "wal.log").stat().st_size, len(good1))

    def test_ttl_expiry(self):
        with MiniDB(self.dir) as db:
            db.set("sesi", "abc", ttl=0.15)
            db.set("abadi", "selamanya")
            self.assertEqual(db.get("sesi"), "abc")
            time.sleep(0.25)
            self.assertIsNone(db.get("sesi"))       # lazy expiration
            self.assertNotIn("sesi", db.keys())
            self.assertEqual(db.get("abadi"), "selamanya")
        # TTL yang sudah lewat juga tidak bangkit lagi setelah reopen.
        with MiniDB(self.dir) as db:
            self.assertIsNone(db.get("sesi"))
            self.assertEqual(db.get("abadi"), "selamanya")

    def test_compaction_preserves_live_keys_and_shrinks(self):
        with MiniDB(self.dir) as db:
            for i in range(50):
                db.set("panas", f"nilai-{i}")       # ditimpa terus
            db.set("tetap", "ada")
            db.set("hapus", "pergi")
            db.delete("hapus")
            db.set("kedaluwarsa", "x", ttl=0.05)
            time.sleep(0.1)
            wal_before = (self.dir / "wal.log").stat().st_size
            db.compact()
            wal_after = (self.dir / "wal.log").stat().st_size
            self.assertEqual(wal_after, 0)
            self.assertLess(wal_after, wal_before)
            self.assertTrue((self.dir / "snapshot.db").exists())
            self.assertEqual(db.get("panas"), "nilai-49")
            self.assertEqual(db.get("tetap"), "ada")
            self.assertIsNone(db.get("hapus"))
            self.assertIsNone(db.get("kedaluwarsa"))
            db.set("baru", "setelah compaction")
        # Snapshot + WAL baru sama-sama terbaca saat reopen.
        with MiniDB(self.dir) as db:
            self.assertEqual(db.get("panas"), "nilai-49")
            self.assertEqual(db.get("tetap"), "ada")
            self.assertEqual(db.get("baru"), "setelah compaction")
            self.assertEqual(db.keys(), ["baru", "panas", "tetap"])

    def test_unicode_and_spaces_roundtrip(self):
        with MiniDB(self.dir) as db:
            db.set("lagu", "Slank — Nggak Ada Matinya 🔥")
            db.set("kunci spasi", "nilai dengan spasi")
        with MiniDB(self.dir) as db:
            self.assertEqual(db.get("lagu"), "Slank — Nggak Ada Matinya 🔥")
            self.assertEqual(db.get("kunci spasi"), "nilai dengan spasi")

    def test_record_format_has_length_and_crc(self):
        # Format fisik: [len 4B][payload][crc32 4B] — verifikasi manual.
        record = _encode_record({"op": "set", "k": "x", "v": "y", "exp": None})
        (length,) = struct.unpack(">I", record[:4])
        body = record[4 : 4 + length]
        (crc,) = struct.unpack(">I", record[4 + length : 8 + length])
        self.assertEqual(len(record), 8 + length)
        self.assertEqual(crc, zlib.crc32(body) & 0xFFFFFFFF)


if __name__ == "__main__":
    unittest.main()

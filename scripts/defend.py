"""Интерактивная защита. Все команды управления адресованы только процессам этого запуска."""
import argparse
import asyncio
import csv
import html
import inspect
import os
import re
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from overlay.dht import record_key
from overlay.experiment.cluster import Cluster
from overlay.experiment.tap import TcpTap
from overlay.protocol.frame import Frame, encode_frame, new_request_id

HELP = """1 версия | 2 таблица | 3 [цель] поиск, STORE, отказ одной копии, чтение
5 фраза  | 6 [first/last/middle/№] | 7 результаты | q выход
ids | target № | ping 127.0.0.1:14004 | find №/hex/miss | get ключ/№
store [№/ключ] [число отказов] | drop № ... | restore | seed [цель] | new
alpha 1 | k 2 | timeout 700 [№] | r 2 | ttl 6 | relays 3
send фраза | repeat | restart | receiver | size 65000 | spoof | replay | route
code id/table/lookup/store/tls/relay/ack/recovery/config | git | help"""


def git(*args):
    return subprocess.check_output(["git", *args], cwd=ROOT, encoding="utf-8").strip()


def version():
    return (git("tag", "--points-at", "HEAD") or "без тега", git("rev-parse", "HEAD"))


def successes(files):
    rows = []
    for path in files:
        with path.open(encoding="utf-8") as f:
            rows.extend(csv.DictReader(f))
    return sum(row["success"] == "True" for row in rows), len(rows)


def evidence():
    root = ROOT / "results/experiments-20261026-053315"
    files = sorted(root.glob("*/run-*/lookups.csv"))
    print("Архив", files[0].relative_to(ROOT))
    print(*files[0].read_text(encoding="utf-8").splitlines()[:3], sep="\n")
    print("scripts/defend.py",inspect.getsource(successes),sep="\n")
    hits, total = successes(files)
    print(f"{hits}/{total} из {len(files)} CSV")


def key(nid):
    return record_key(bytes.fromhex(nid)).hex()


class LabTap(TcpTap):
    """Не блокировать Windows на connect к уже остановленному локальному процессу."""
    async def _on_client(self, reader, writer):
        if not self.lab.alive(self.index):
            writer.close()
            return
        await super()._on_client(reader, writer)


class Lab(Cluster):
    src = 1

    def __init__(self, path, port):
        super().__init__(str(path), 15, base_port=port, start_delay_s=0.1)
        self.path = path
        self.taps = {}
        self.overrides = {}
        self.last = None
        self.holders = []
        self.watch = path / "capture.log"
        self.watch.touch()

    def config(self, i):
        cfg = super().config(i)
        cfg.update(self.overrides.get(i, {}))
        cfg["ADVERTISE_PORT"] = self.port(i) + 2000
        if i:
            cfg["BOOTSTRAP_PEERS"] = [f"{self.node_ids[0]}@127.0.0.1:{self.port(0)+2000}"]
        return cfg

    def num(self, nid):
        return next((i + 1 for i, x in self.node_ids.items() if x == nid), nid[:8])

    def index(self, s):
        s = str(s).lower()
        for i, nid in self.node_ids.items():
            if s in (str(i+1), nid, key(nid)):
                return i
        raise ValueError("Нужен номер, полный NodeID или ключ своего узла. См. ids")

    def live(self, i, *args, **kw):
        if not self.alive(i):
            raise ValueError(f"Узел {i+1} выключен. Для запуска введите restore")
        return self.call(i, *args, **kw)

    def choose(self, i):
        if i == self.src:
            raise ValueError("Инициатор №2 не может отправить себе")
        self.dst = i
        nid = self.node_ids[i]
        print(f"Цель №{i+1}   NodeID {nid}\nКлюч записи {key(nid)}")
        self.holders = []

    def table(self):
        tab = self.live(self.src, "table")
        print(f"№2   k={tab['k']}   контактов {tab['size']} из {self.n-1} других узлов")
        known = set()
        for b in tab["buckets"]:
            ids = [self.num(c["node_id"]) for c in b["contacts"]]
            known.update(ids)
            print(f"bucket {b['index']}   {b['fill']}/{tab['k']}   узлы", *ids)
        return known

    def find(self, s=None):
        target = self.node_ids[self.dst]
        if s == "miss":
            target = secrets.token_hex(32)
        elif s:
            target = s if len(s) == 64 else self.node_ids[self.index(s)]
        r = self.live(self.src, "lookup", target=target)
        print(f"LOOKUP {target}   был в таблице={r['target_in_table_before']}")
        for rd in r["rounds"]:
            print("  раунд", rd["iteration"], "опрос", [self.num(x) for x in rd["queried"]],
                  "новых", rd["new"], "отказов", len(rd["failed"]))
        print(f"Ответ цели={r['success']}   RPC={r['rpc_count']}   {r['duration_ms']} мс",
              r["timeouts"] + r["errors"])

    def get(self, s=None):
        k = key(self.node_ids[self.dst]) if not s else (
            s if len(s) == 64 else key(self.node_ids[self.index(s)]))
        r = self.live(self.src, "find_key", key=k)
        print(f"FIND_VALUE {k[:12]}   найдено={r['success']}   версия={r['record_seq']}",
              "источник", self.num(r["record_from"]) if r["record_from"] else "—")
        print("Копии (источник, версия)", r["record_copies"], "RPC", r["rpc_count"])
        return r

    def store(self, count=0):
        r = self.live(self.dst, "publish")
        self.holders = [self.index(x) for x in r["acks"]]
        if not 0 <= count <= len(self.holders):
            raise ValueError(f"Допустимо отключить 0..{len(self.holders)} подтверждённых хранителей")
        print("STORE", r["key"][:12], "успех", r["ok"], "ACK от", [i+1 for i in self.holders])
        if count:
            self.drop(sorted(self.holders, key=lambda i: i in (0, self.src))[:count])
        else:
            self.get()

    def drop(self, ids):
        if not ids or any(i not in self.holders for i in ids):
            raise ValueError("Выберите номера из ACK последнего STORE")
        for i in ids:
            if self.alive(i):
                self.kill(i)
                print("Остановлен хранитель", i+1)
        try:
            if self.src in self.holders:
                reader = next(i for i in self.alive_nodes() if i != self.dst and i not in self.holders)
                r = self.live(reader, "find_key", key=key(self.node_ids[self.dst]))
                print("FIND_VALUE с узла", reader+1, "версия", r["record_seq"],
                      "источник",self.num(r["record_from"]) if r["record_from"] else "—",r["record_copies"])
            else:
                self.get()
        finally:
            self.restore()

    def restore(self):
        seed_restarted = not self.alive(0)
        for i in range(self.n):
            if not self.alive(i):
                self.restart(i)
                print("Вновь в сети", i+1)
        if seed_restarted:
            peer = self.src
            print("Возврат seed через один контакт №2")
            self.live(0,"join",peers=[f"{self.node_ids[peer]}@127.0.0.1:{self.port(peer)+2000}"])

    def change(self, i, **kw):
        self.restore()
        self.overrides.setdefault(i, {}).update(kw)
        self.kill(i)
        self.restart(i)
        print(f"№{i+1} перезапущен с прежним ключом", kw)
        if i == self.src:
            self.last = None

    def capture(self, text, before, r):
        lines = [time.strftime("%H:%M:%S") + "  TcpTap | " + r["tunnel_id"][:10] + " | поиск UTF-8 " + repr(text[:55])]
        for nid in r["route"][1:-1]:
            i = self.index(nid)
            tap = self.taps[i]
            streams = []
            for j, chunks in enumerate(tap.recorded):
                delta = chunks[before[i][j] if j < len(before[i]) else 0:]
                for direction in ("c2s", "s2c"):
                    streams.append(b"".join(b for d,b in delta if d == direction))
            size = sum(map(len, streams))
            found = any(text.encode() in s for s in streams)
            result = ("НАЙДЕНА" if found else "совпадений нет") if size else "нет данных"
            lines.append(f"№{i+1} порт {tap.listen_port}  {size} байт  {result}  relay-{i+1}.pcap")
            if size:
                lines.append("  TCP  " + max(streams,key=len)[:24].hex(" "))
            for t in self.live(i, "tunnels")["active"]:
                if t["tunnel_id"] == r["tunnel_id"]:
                    lines.append(f"  TUNNEL_DATA  туда {t['cells_fwd']}  обратно {t['cells_back']}")
        print(*lines, sep="\n")
        with self.watch.open("a", encoding="utf-8") as f:
            print(*lines, sep="\n", file=f)

    def show(self, r):
        print("Маршрут", " → ".join(str(self.num(x)) for x in r["route"]),
              "  tunnel", r["tunnel_id"][:10])
        print("APP_ACK", r["status"], "  message_id", r["message_id"], "  TLS", r["session"])
        self.last = r

    def send(self, text):
        if not text:
            raise ValueError("Укажите фразу после команды")
        before = {i: [len(a) for a in t.recorded] for i,t in self.taps.items()}
        r = self.live(self.src, "send", to=self.node_ids[self.dst], text=text)
        if not r.get("route"):
            print("Нет ACK", r["error"], "попыток", r["attempts"])
            return False
        self.show(r)
        self.capture(text, before, r)
        rec = next((x for x in self.live(self.dst, "history") if x["message_id"] == r["message_id"]
                    and x["dir"] == "received"), None)
        print("У получателя", repr(rec["text"][:75]) if rec else "нет записи")
        return True

    def current(self):
        if not self.last or self.last["route"][-1] != self.node_ids[self.dst]:
            raise ValueError("Сначала отправьте сообщение выбранной цели командой 5 фраза")
        return self.last

    def repeat(self, restart=False):
        old = self.current()
        if restart:
            self.change(self.dst)
            time.sleep(0.6)
        r = self.live(self.src, "repeat")
        self.show(r)
        entries = self.live(self.dst, "history", limit=200)
        print("Тот же ID", r["message_id"] == old["message_id"], "новая сессия", old["session"] != r["session"],
              "получений в журнале", sum(e["dir"] == "received" and e["message_id"] == r["message_id"] for e in entries))

    def fail(self, which):
        old = self.current()
        hops = [self.index(x) for x in old["route"][1:-1]]
        choices = {"first": hops[0], "last": hops[-1]}
        if len(hops) >= 3:
            choices["middle"] = hops[len(hops)//2]
        i = choices[which] if which in choices else self.index(which)
        if i not in hops:
            raise ValueError("Допустимы только активные ретрансляторы " + str([x+1 for x in hops]))
        print("ACTIVE", [self.num(x) for x in old["route"]], "остановка №", i+1)
        self.kill(i)
        end = time.monotonic() + 16
        seen = set()
        while time.monotonic() < end:
            t = self.live(self.src, "tunnels")
            for h in t["active"] + t["history"]:
                if h["tunnel_id"] == old["tunnel_id"] and h["state"] not in seen:
                    seen.add(h["state"])
                    print(h["state"], h["close_reason"], "пропусков", h["misses"])
            for rec in t["recoveries"]:
                if rec["dead_tunnel"] == old["tunnel_id"]:
                    print("Восстановлен за", rec["recovery_ms"], "мс от DEAD. Новый путь",
                          [self.num(x) for x in rec["new_route"]])
                    self.send("После отказа узла " + str(i+1))
                    return
            time.sleep(.12)
        print("Нет подтверждения восстановления за 16 с. Проверьте журнал и route.")

    def size(self, n):
        if not 1 <= n <= 1000000:
            raise ValueError("Размер вне диапазона 1..1000000")
        try:
            print("Кадр с заголовком", len(encode_frame(Frame(1, new_request_id(), bytes(n)))), "байт")
        except ValueError as e:
            print("Кодировщик отклонил кадр", e)
        if n <= 65000:
            print("Сетевой ECHO", n, "байт", self.live(self.src, "echo_size", host="127.0.0.1",
                                                     port=self.port(self.dst)+2000, size=n))
        else:
            print("ECHO допускает до 65000 байт")
        try:
            if n <= 16384:
                self.send("X"*n)
            else:
                print(self.live(self.src, "send_size", to=self.node_ids[self.dst], size=n))
        except RuntimeError as e:
            print("APP_MESSAGE", n, "байт", e)

    def execute(self, line):
        cmd, _, arg = line.strip().partition(" ")
        args = arg.split()
        if cmd == "1":
            print(*version(), sep="\n")
            print("git status", git("status", "--short") or "чисто")
        elif cmd == "2":
            self.table()
            self.choose(self.dst)
        elif cmd in ("3","store"):
            if args:
                self.choose(self.index(args[0]))
            if cmd == "3":
                self.find()
            self.store(int(args[1]) if len(args)>1 else int(cmd=="3"))
        elif cmd == "find":
            self.find(arg)
        elif cmd == "get":
            self.get(arg)
        elif cmd == "drop":
            self.drop([self.index(x) for x in args])
        elif cmd == "target":
            self.choose(self.index(arg))
        elif cmd == "ids":
            for i,nid in self.node_ids.items():
                print(i+1, "up" if self.alive(i) else "down", self.port(i)+2000, nid, key(nid))
        elif cmd == "ping":
            host, port = arg.split(":")
            if host != "127.0.0.1" or int(port)-2000-self.base_port not in range(self.n):
                raise ValueError("Только локальные адреса из ids")
            print(self.live(self.src, "ping", host=host, port=int(port)))
        elif cmd in ("5","send"):
            if self.send(arg) and cmd=="5":
                self.repeat()
        elif cmd in ("restart","repeat"):
            self.repeat(cmd=="restart")
        elif cmd == "6":
            self.fail(arg or "first")
        elif cmd == "7":
            evidence()
        elif cmd == "route":
            for h in self.live(self.src, "tunnels")["active"]:
                if h["role"] == "initiator":
                    print(h["state"], [self.num(x) for x in h["route_full"]], h["tunnel_id"])
        elif cmd == "size":
            self.size(int(arg))
        elif cmd in ("alpha","k","relays","timeout","r","ttl"):
            n = int(args[0])
            low,high = {"ttl":(2,300),"timeout":(50,30000),"relays":(2,7),"r":(1,self.n-1)}.get(cmd,(1,64))
            if not low <= n <= high:
                raise ValueError(f"{low}..{high}")
            if cmd in ("alpha","k"):
                self.change(self.src, **{("ALPHA" if cmd=="alpha" else "K_BUCKET_SIZE"):n})
                self.table()
                self.find()
                if cmd == "k" and n < self.k:
                    print("Ответы с числом контактов > k отклоняются в DhtRpc._contacts. Возврат k =",self.k)
                    self.change(self.src,K_BUCKET_SIZE=self.k)
            elif cmd=="relays":
                self.change(self.src,TUNNEL_RELAYS=n)
                self.send("Проверка маршрута")
            elif cmd=="r":
                self.change(self.dst,REPLICATION_FACTOR=n,STORE_MIN_ACKS=min(2,n))
                self.store()
            elif cmd=="timeout":
                self.change(self.src,READ_TIMEOUT_MS=n)
                i = self.index(args[1]) if len(args)>1 else self.dst
                if i == self.src:
                    raise ValueError("Выберите другой узел")
                self.live(self.src,"ping",host="127.0.0.1",port=self.port(i)+2000)
                self.find(str(i+1))
                self.live(i,"freeze",seconds=n/1000+2)
                self.find(str(i+1))
                self.kill(i)
                print("После завершения процесса")
                self.find(str(i+1))
                self.restore()
            else:
                self.change(self.dst,RECORD_TTL_S=n,REPUBLISH_INTERVAL_S=n//2)
                self.store()
                if not self.holders:
                    raise ValueError("Нет подтверждённых копий")
                holder = self.holders[0]
                k = key(self.node_ids[self.dst])
                print("Локальная копия №",holder+1,self.live(holder,"local_record",key=k))
                self.kill(self.dst)
                print("Издатель остановлен, ожидание", n, "с")
                time.sleep(n+.35)
                print("После TTL на том же узле",self.live(holder,"local_record",key=k))
                self.get()
                self.overrides[self.dst].update(RECORD_TTL_S=180,REPUBLISH_INTERVAL_S=90)
                self.restore()
        elif cmd == "receiver":
            self.restore()
            self.kill(self.dst)
            print("Получатель",self.dst+1,"остановлен")
            try:
                self.send("Проверка доступности")
            finally:
                self.restore()
        elif cmd == "restore":
            self.restore()
        elif cmd == "seed":
            self.restore()
            self.kill(0)
            print("Seed №1 выключен")
            self.find(arg)
        elif cmd == "new":
            self.restore()
            if self.n >= len(self.taps):
                raise ValueError("Резерв портов исчерпан")
            i = self.n
            self.n += 1
            self.start_node(i)
            print("Новый узел", i+1, self.node_ids[i], "контактов", self.live(i,"table")["size"])
            self.find(str(i+1))
        elif cmd in ("spoof","replay"):
            test = "identity_public_key_substitution_rejected" if cmd=="spoof" else "replay_from_finished_session_rejected"
            subprocess.run([sys.executable,"-m","pytest","-v","tests/test_stage4_security.py::test_"+test],check=True)
        elif cmd == "code":
            show_code(arg)
        elif cmd == "git":
            print(git("log","-12","--oneline"))
        elif cmd:
            print(HELP)



def show_code(topic):
    paths = {"id":("identity/identity","canonical_encode"),"table":("routing/contact","bucket_index"),
             "lookup":("dht/lookup","while res.iterations"),"store":("node/node","async def put_record"),
             "tls":("security/tls","if expected_node_id"),"relay":("tunnel/manager","def select_relays"),
             "ack":("app/messaging","async def on_app_message"),"recovery":("app/messaging","async def _recover"),
             "config":("config","K_BUCKET_SIZE:")}
    path, needle = paths[topic]
    file = ROOT/"overlay"/(path+".py")
    lines = file.read_text(encoding="utf-8").splitlines()
    start = next(i for i,s in enumerate(lines) if needle in s)
    print(file.relative_to(ROOT),start+1)
    for i in range(start,min(start+32,len(lines))):
        print(f"{i+1:4} {lines[i]}")


def console(lab, args):
    print("Запускаю 15 узлов на loopback…", lab.path, flush=True)
    with lab:
        timing = lab.start_all()
        summary = f"15 узлов за {timing['join_s']:.2f} с"
        print(summary)
        (lab.path/"start.txt").write_text(summary+"\n"+"\n".join(version()),encoding="utf-8")
        contacts = lab.table()
        lab.choose(next((i for i in reversed(range(2,lab.n)) if i+1 not in contacts),lab.n-1))
        page = lab.path/"slides.html"
        slides(page, *version(), live=f"При запуске у №2 было {len(contacts)} контактов. "
               f"Цель №{lab.dst+1}, ключ {key(lab.node_ids[lab.dst])[:12]}…",
               contacts="Соседи №2 при запуске — " + ", ".join(map(str, sorted(contacts))))
        print("Слайды",page)
        if args.windows and os.name == "nt":
            for name in ("log","capture"):
                subprocess.Popen([sys.executable,__file__,"--watch",name,"--path",str(lab.path)],
                                 creationflags=subprocess.CREATE_NEW_CONSOLE)
            try:
                os.startfile(page)
            except OSError as err:
                print("Откройте slides.html из каталога запуска",err)
        print(HELP)
        while True:
            try:
                line = input("p2p> ")
                if line.strip() in ("q","exit","quit"):
                    break
                lab.execute(line)
            except (EOFError,KeyboardInterrupt):
                break
            except Exception as e:
                print(type(e).__name__,e,flush=True)
                if args.strict:
                    raise
    print("Узлы остановлены")


def watch(path, name):
    file = path/("capture.log" if name=="capture" else "state/node-02/logs/node.log")
    print("TcpTap — данные локальных TCP-потоков, служебные заголовки PCAP синтетические"
          if name=="capture" else "№2  |  журнал инициатора (выборка событий)",file)
    pos = 0
    while not (path/"done").exists():
        with file.open(encoding="utf-8") as f:
            f.seek(pos)
            for s in f:
                if name=="capture" or any(x in s for x in ("tunnel.","app.","recovery.","lookup.done","e2e.")):
                    print(s.rstrip(),flush=True)
            pos = f.tell()
        time.sleep(.25)


def slides(page, tag, sha, live="Связи на разных уровнях одной сети",
           contacts="Команда 2 показывает соседей инициатора"):
    source = (ROOT/"docs/report/defence.html.in").read_text(encoding="utf-8")
    blocks = (ROOT/"AI-DECLARATION.md").read_text(encoding="utf-8").strip().split("\n\n")[1:]
    paragraphs = [re.sub(r"\*\*(.+?)\*\*",r"<b>\1</b>",html.escape(x)) for x in blocks]
    source = source.replace("{{DECLARATION}}","\n".join(f"<p>{x}</p>" for x in paragraphs))
    for k,v in dict(TAG=tag,SHA=sha,LIVE=live,CONTACTS=contacts).items():
        source = source.replace("{{"+k+"}}",html.escape(v))
    page.write_text(source,encoding="utf-8")


async def main(args):
    runs = ROOT/"runs"
    runs.mkdir(exist_ok=True)
    path = Path(tempfile.mkdtemp(dir=runs,prefix="live-"))
    lab = Lab(path,args.port)
    try:
        for i in range(lab.n+4):
            t = LabTap(lab.port(i)+2000,lab.port(i),pcap_path=str(path/f"relay-{i+1}.pcap"))
            t.lab, t.index = lab, i
            lab.taps[i] = t
            await t.start()
        await asyncio.to_thread(console,lab,args)
    finally:
        for t in lab.taps.values():
            await t.stop()
        (path/"done").touch()


if __name__ == "__main__":
    os.chdir(ROOT)
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--windows",action="store_true",help="Открыть журнал, захват и слайды")
    ap.add_argument("--port",type=int,default=12001)
    ap.add_argument("--watch",choices=["log","capture"])
    ap.add_argument("--path",type=Path)
    ap.add_argument("--strict",action="store_true")
    ap.add_argument("--results",action="store_true")
    ap.add_argument("--export",type=Path,help="Сохранить слайды версии defense-v1 без параметров запуска")
    args = ap.parse_args()
    if args.export:
        slides(args.export,"defense-v1",git("rev-parse","--verify","defense-v1^{commit}"))
    elif args.results:
        evidence()
    elif args.watch:
        watch(args.path,args.watch)
    else:
        asyncio.run(main(args))

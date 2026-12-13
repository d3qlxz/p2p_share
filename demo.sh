#!/usr/bin/env bash
set -euo pipefail

make all

WORK="$(mktemp -d /tmp/p2p_demo.XXXXXX)"
PIDS=()

cleanup() {
    for pid in "${PIDS[@]}"; do
        kill "$pid" 2>/dev/null || true
    done
    wait 2>/dev/null || true
    rm -rf "$WORK"
}
trap cleanup EXIT

wait_port() {
    local port="$1"
    python3 - "$port" << 'PYEOF'
import socket, sys, time
port = int(sys.argv[1])
for _ in range(60):
    try:
        s = socket.create_connection(("127.0.0.1", port), timeout=0.2)
        s.close()
        sys.exit(0)
    except OSError:
        time.sleep(0.05)
sys.exit(1)
PYEOF
}

wait_tracker_peers() {
    local fname="$1"
    local want="$2"
    python3 - "$fname" "$want" << 'PYEOF'
import socket, sys, time
fname, want = sys.argv[1], int(sys.argv[2])
for _ in range(60):
    try:
        s = socket.create_connection(("127.0.0.1", 19000), timeout=0.5)
        s.sendall(f"GET {fname}\n".encode())
        data = s.recv(4096).decode()
        s.close()
        first = data.splitlines()[0] if data else ""
        if want == 0 and first == "NOFILE":
            sys.exit(0)
        parts = first.split()
        if len(parts) >= 4 and parts[0] == "FILE" and int(parts[3]) >= want:
            sys.exit(0)
    except OSError:
        pass
    time.sleep(0.05)
sys.exit(1)
PYEOF
}

stop_proc() {
    local pid="$1"
    kill -TERM "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
}

mkdir -p "$WORK"/{s1,c1,s2a,s2b,c2,s3,p2,p3,s4a,s4b,c4,s5,c5,s7,c7,sm1,cm1,sm4,sm2,sr,cr}

./tracker -p 19000 -t 6 -l "$WORK/tracker.log" >/dev/null 2>&1 &
TRACKER_PID=$!
PIDS+=("$TRACKER_PID")
wait_port 19000

out="$(./peer -P 19000 list)"
[ "$out" = "FILES 0" ]
echo "OK: M1.3 LIST (пустая таблица)"

./tracker -p 19001 -m 1 >/dev/null 2>&1 &
FULL_PID=$!
PIDS+=("$FULL_PID")
wait_port 19001

python3 - << 'PYEOF'
import socket

def req(port, line):
    s = socket.create_connection(("127.0.0.1", port), timeout=2)
    s.sendall((line + "\n").encode())
    resp = s.recv(1024).decode().strip()
    s.close()
    return resp

h1 = "0" * 32
h2 = "1" * 32
assert req(19001, f"ANNOUNCE a.bin 100 {h1} 19991") == "OK"
assert req(19001, f"ANNOUNCE a.bin 100 {h1} 19991") == "OK"
assert req(19001, f"ANNOUNCE a.bin 100 {h2} 19992") == "ERR conflict"
assert req(19001, f"ANNOUNCE b.bin 100 {h1} 19992") == "ERR full"
PYEOF
stop_proc "$FULL_PID"
echo "OK: ФТ-5 и ФТ-6 (ERR full и ERR conflict)"

head -c 262144 /dev/urandom > "$WORK/s1/file1.bin"
./peer -P 19000 -p 19101 -d "$WORK/s1" -l "$WORK/s1.log" seed file1.bin >/dev/null 2>&1 &
S1_PID=$!
PIDS+=("$S1_PID")
wait_port 19101
wait_tracker_peers file1.bin 1

./peer -P 19000 -p 0 -d "$WORK/c1" -l "$WORK/c1.log" get file1.bin
cmp "$WORK/s1/file1.bin" "$WORK/c1/file1.bin"
stop_proc "$S1_PID"
echo "OK: сценарий 1 (1 сид -> 1 качающий, cmp, M1.2, M1.5)"

head -c 524288 /dev/urandom > "$WORK/s2a/file2.bin"
cp "$WORK/s2a/file2.bin" "$WORK/s2b/file2.bin"
./peer -P 19000 -p 19103 -D 15 -d "$WORK/s2a" seed file2.bin >/dev/null 2>&1 &
S2A_PID=$!
PIDS+=("$S2A_PID")
./peer -P 19000 -p 19104 -D 15 -d "$WORK/s2b" seed file2.bin >/dev/null 2>&1 &
S2B_PID=$!
PIDS+=("$S2B_PID")
wait_port 19103
wait_port 19104
wait_tracker_peers file2.bin 2

./peer -P 19000 -p 0 -d "$WORK/c2" -l "$WORK/c2.log" get file2.bin
cmp "$WORK/s2a/file2.bin" "$WORK/c2/file2.bin"
grep -q ":19103" "$WORK/c2.log"
grep -q ":19104" "$WORK/c2.log"
stop_proc "$S2A_PID"
stop_proc "$S2B_PID"
echo "OK: сценарий 2 (2 сида, куски получены от обоих)"

head -c 131072 /dev/urandom > "$WORK/s3/relay.bin"
./peer -P 19000 -p 19105 -d "$WORK/s3" seed relay.bin >/dev/null 2>&1 &
S3_PID=$!
PIDS+=("$S3_PID")
wait_port 19105
wait_tracker_peers relay.bin 1

./peer -P 19000 -p 19106 -d "$WORK/p2" -l "$WORK/p2.log" get relay.bin >/dev/null 2>&1 &
P2_PID=$!
PIDS+=("$P2_PID")
wait_port 19106
wait_tracker_peers relay.bin 2

stop_proc "$S3_PID"
./peer -P 19000 -p 0 -d "$WORK/p3" -l "$WORK/p3.log" get relay.bin
cmp "$WORK/s3/relay.bin" "$WORK/p3/relay.bin"
stop_proc "$P2_PID"
echo "OK: сценарий 3 (качающий стал сидом, 3-й пир скачал у 2-го)"

head -c 524288 /dev/urandom > "$WORK/s4a/failover.bin"
cp "$WORK/s4a/failover.bin" "$WORK/s4b/failover.bin"
./peer -P 19000 -p 19107 -D 50 -d "$WORK/s4a" seed failover.bin >/dev/null 2>&1 &
S4A_PID=$!
PIDS+=("$S4A_PID")
./peer -P 19000 -p 19108 -D 50 -d "$WORK/s4b" seed failover.bin >/dev/null 2>&1 &
S4B_PID=$!
PIDS+=("$S4B_PID")
wait_port 19107
wait_port 19108
wait_tracker_peers failover.bin 2

./peer -P 19000 -p 0 -d "$WORK/c4" -l "$WORK/c4.log" get failover.bin &
C4_PID=$!
PIDS+=("$C4_PID")
sleep 0.3
kill -9 "$S4A_PID" 2>/dev/null || true
wait "$S4A_PID" 2>/dev/null || true
wait "$C4_PID"
cmp "$WORK/s4b/failover.bin" "$WORK/c4/failover.bin"
stop_proc "$S4B_PID"
echo "OK: сценарий 4 (падение одного сида посреди загрузки)"

: > "$WORK/s5/empty.bin"
head -c 50000 /dev/urandom > "$WORK/s5/odd.bin"
./peer -P 19000 -p 19109 -d "$WORK/s5" seed-dir >/dev/null 2>&1 &
S5_PID=$!
PIDS+=("$S5_PID")
wait_port 19109
wait_tracker_peers empty.bin 1
wait_tracker_peers odd.bin 1

./peer -P 19000 -p 0 -d "$WORK/c5" get empty.bin >/dev/null &
G1_PID=$!
./peer -P 19000 -p 0 -d "$WORK/c5" get odd.bin >/dev/null &
G2_PID=$!
wait "$G1_PID"
wait "$G2_PID"
cmp "$WORK/s5/empty.bin" "$WORK/c5/empty.bin"
cmp "$WORK/s5/odd.bin" "$WORK/c5/odd.bin"
echo "OK: сценарий 5 и M2.5 (файл 0 B, некратный размер, раздача каталога)"

python3 - << 'PYEOF'
import socket

def req(port, line):
    s = socket.create_connection(("127.0.0.1", port), timeout=2)
    s.sendall((line + "\n").encode())
    resp = s.recv(1024).decode().strip()
    s.close()
    return resp

assert req(19000, "GET ../etc/passwd") == "ERR bad_name"
assert req(19000, "GET nonexistent_file_xyz") == "NOFILE"
assert req(19109, "PIECE ../etc/passwd 0") == "ERR bad_name"
PYEOF
echo "OK: сценарий 6 (отклонён ../etc/passwd, NOFILE на несуществующий файл)"

C8_PIDS=()
for i in $(seq 1 20); do
    mkdir -p "$WORK/c8_$i"
    ./peer -P 19000 list >/dev/null &
    C8_PIDS+=("$!")
    ./peer -P 19000 -p 0 -d "$WORK/c8_$i" get odd.bin >/dev/null 2>&1 &
    C8_PIDS+=("$!")
done
for pid in "${C8_PIDS[@]}"; do
    wait "$pid"
done
for i in $(seq 1 20); do
    cmp "$WORK/s5/odd.bin" "$WORK/c8_$i/odd.bin"
done
stop_proc "$S5_PID"
echo "OK: сценарий 8 (20 одновременных клиентов на трекере и пире)"

head -c 65536 /dev/urandom > "$WORK/s7/bad.bin"
./peer -P 19000 -p 19110 -C -d "$WORK/s7" seed bad.bin >/dev/null 2>&1 &
S7_PID=$!
PIDS+=("$S7_PID")
wait_port 19110
wait_tracker_peers bad.bin 1

if ./peer -P 19000 -p 0 -d "$WORK/c7" get bad.bin >/dev/null 2>&1; then
    exit 1
fi
[ ! -e "$WORK/c7/bad.bin" ]
[ ! -e "$WORK/c7/bad.bin.part" ]
[ ! -e "$WORK/c7/bad.bin.part.map" ]
stop_proc "$S7_PID"
echo "OK: сценарий 7 (испорченные данные отброшены, .part удалён)"

head -c 45000 /dev/urandom > "$WORK/sm1/custom.bin"
./peer -P 19000 -p 19111 -c 4096 -d "$WORK/sm1" seed custom.bin >/dev/null 2>&1 &
SM1_PID=$!
PIDS+=("$SM1_PID")
wait_port 19111
wait_tracker_peers custom.bin 1

list_out="$(./peer -P 19000 list)"
printf '%s\n' "$list_out" | grep -q "custom.bin 45000 1 4096"
./peer -P 19000 -p 0 -d "$WORK/cm1" get custom.bin
cmp "$WORK/sm1/custom.bin" "$WORK/cm1/custom.bin"
stop_proc "$SM1_PID"
echo "OK: M1.1 и M1.3 (размер куска 4096 без перекомпиляции и LIST)"

head -c 32768 /dev/urandom > "$WORK/sm4/limit.bin"
./peer -P 19000 -p 19112 -m 2 -d "$WORK/sm4" seed limit.bin >/dev/null 2>&1 &
SM4_PID=$!
PIDS+=("$SM4_PID")
wait_port 19112
wait_tracker_peers limit.bin 1

python3 - << 'PYEOF'
import socket, time

s1 = socket.create_connection(("127.0.0.1", 19112), timeout=2)
s2 = socket.create_connection(("127.0.0.1", 19112), timeout=2)
time.sleep(0.1)

s3 = socket.create_connection(("127.0.0.1", 19112), timeout=2)
resp = s3.recv(1024).decode().strip()
s3.close()
assert resp == "ERR busy", resp

s1.close()
s2.close()
time.sleep(0.1)

s4 = socket.create_connection(("127.0.0.1", 19112), timeout=2)
s4.sendall(b"PIECE limit.bin 0\n")
hdr = b""
while not hdr.endswith(b"\n"):
    hdr += s4.recv(1)
assert hdr.decode().strip() == "DATA 16384", hdr
rem = 16384
while rem > 0:
    chunk = s4.recv(rem)
    assert chunk
    rem -= len(chunk)
s4.close()
PYEOF
stop_proc "$SM4_PID"
echo "OK: M1.4 (лимит 2 отдачи: 3-й получает ERR busy, после освобождения подключается)"

head -c 16384 /dev/urandom > "$WORK/sm2/ttl.bin"
./peer -P 19000 -p 19113 -H 2 -d "$WORK/sm2" seed ttl.bin >/dev/null 2>&1 &
SM2_PID=$!
PIDS+=("$SM2_PID")
wait_port 19113
wait_tracker_peers ttl.bin 1

kill -9 "$SM2_PID" 2>/dev/null || true
wait "$SM2_PID" 2>/dev/null || true
sleep 7
wait_tracker_peers ttl.bin 0
echo "OK: M2.2 (выключенный пир удалён трекером по TTL)"

head -c 524288 /dev/urandom > "$WORK/sr/resume.bin"
./peer -P 19000 -p 19114 -D 40 -d "$WORK/sr" seed resume.bin >/dev/null 2>&1 &
SR_PID=$!
PIDS+=("$SR_PID")
wait_port 19114
wait_tracker_peers resume.bin 1

./peer -P 19000 -p 0 -d "$WORK/cr" -l "$WORK/cr1.log" get resume.bin >/dev/null 2>&1 &
CR1_PID=$!
PIDS+=("$CR1_PID")
for _ in $(seq 1 40); do
    [ -f "$WORK/cr/resume.bin.part.map" ] && break
    sleep 0.05
done
sleep 0.4
kill -9 "$CR1_PID" 2>/dev/null || true
wait "$CR1_PID" 2>/dev/null || true

[ -f "$WORK/cr/resume.bin.part" ]
[ -f "$WORK/cr/resume.bin.part.map" ]

./peer -P 19000 -p 0 -d "$WORK/cr" -l "$WORK/cr2.log" get resume.bin
cmp "$WORK/sr/resume.bin" "$WORK/cr/resume.bin"
grep -Eq "возобновление загрузки resume\.bin: уже готово [1-9]" "$WORK/cr2.log"
stop_proc "$SR_PID"
echo "OK: M2.3 (докачка после kill -9 по карте .part.map)"

echo "Все сценарии успешно пройдены"
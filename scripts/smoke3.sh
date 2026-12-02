#!/usr/bin/env bash
# M4 双实例群聊验收：跨实例扇出 + 邀请补历史 + 踢人/退群失权 + 解散只读 + 水位对齐
# 拓扑：logic + gw-1(8081) + gw-2(8083)；bob 两台设备分属两台 gateway，carol1/dave1 各一台
# 每个设备独立 -dir：两个进程不能共享同一份缓存文件；群缓存布局 <-dir>/<uid>/g_<gid>.json
set -u
cd "$(dirname "$0")/.."

CACHE=.imcli_smoke3
rm -rf "$CACHE"
rm -f /tmp/s3_*.log /tmp/s3_hold_*.pid
RUN=$(date +%s)
G1="g1-$RUN"; G2="g2-$RUN"; G3="g3-$RUN"; G4="g4-$RUN"; G5="g5-$RUN"
GW1=ws://127.0.0.1:8081/ws
GW2=ws://127.0.0.1:8083/ws
AUTH=http://127.0.0.1:8082

docker compose up -d 2>/dev/null   # 幂等：容器已在运行则无操作

# 等依赖就绪：冷启动时 MySQL 初始化要几十秒，未就绪就起服务会假失败
READY=0
for _ in $(seq 1 60); do
  if docker exec im-mysql mysql -uroot -pimdev123 im -N -e "SELECT 1" > /dev/null 2>&1 \
     && [ "$(docker exec im-redis redis-cli ping 2>/dev/null)" = "PONG" ]; then
    READY=1; break
  fi
  sleep 2
done
[ "$READY" = "1" ] || { echo "SMOKE3 FAIL: mysql/redis not ready after 120s"; exit 1; }

# 防旧进程假阳性：启动前所有端口必须空闲
for p in 8081 8083 9002 8082; do
  if netstat -ano | grep LISTENING | grep -Eq ":$p[[:space:]]"; then
    echo "SMOKE3 FAIL: port $p already occupied (stale process?)"; exit 1
  fi
done

PIDS=()
./bin/logic.exe   > /tmp/s3_logic.log 2>&1 & PIDS+=($!)
./bin/gateway.exe > /tmp/s3_gw1.log   2>&1 & PIDS+=($!)
./bin/gateway.exe -config configs/config.gw2.json > /tmp/s3_gw2.log 2>&1 & PIDS+=($!)
sleep 1

cleanup() {
  for p in "${PIDS[@]}"; do kill "$p" 2>/dev/null; done
  # 长连接设备的 stdin 保持进程（process substitution 里的 sleep）也要杀掉
  for f in /tmp/s3_hold_*.pid; do
    [ -f "$f" ] && { kill "$(cat "$f")" 2>/dev/null; rm -f "$f"; }
  done
  wait 2>/dev/null
}
fail() {
  echo "SMOKE3 FAIL: $1"
  for f in /tmp/s3_*.log; do
    [ -f "$f" ] && { echo "=== $f ==="; cat "$f"; }
  done
  cleanup; exit 1
}
dbq() { docker exec im-mysql mysql -uroot -pimdev123 im -N -e "$1" 2>/dev/null; }
pw()  { case "$1" in alice) echo alice123;; bob) echo bob12345;; carol) echo carol123;; dave) echo dave12345;; esac; }

# 注册幂等：重复运行 409 无妨
for u in alice bob carol dave; do
  curl -s -X POST "$AUTH/register" -d '{"username":"'"$u"'","password":"'"$(pw "$u")"'"}' > /dev/null
done

# /login 拿 access token（响应字段 access_token）
token() {
  curl -s -X POST "$AUTH/login" -d '{"username":"'"$1"'","password":"'"$(pw "$1")"'"}' \
    | sed -n 's/.*"access_token":"\([^"]*\)".*/\1/p'
}
AT_ALICE=$(token alice); AT_CAROL=$(token carol); AT_DAVE=$(token dave)
[ -n "$AT_ALICE" ] && [ -n "$AT_CAROL" ] && [ -n "$AT_DAVE" ] || fail "login: empty access token"

# hcode：发请求取状态码，响应体留在 /tmp/s3_http_body 供字段断言
hcode() { curl -s -o /tmp/s3_http_body -w '%{http_code}' "$@"; }

# alice 建群，初始成员 bob/carol；创建返回 201 + {"id":...}
CODE=$(hcode -X POST "$AUTH/groups" -H "Authorization: Bearer $AT_ALICE" \
  -d '{"name":"smoke3-'"$RUN"'","members":["bob","carol"]}')
[ "$CODE" = "201" ] || fail "create group: want 201, got $CODE ($(cat /tmp/s3_http_body))"
GID=$(sed -n 's/.*"id":"\([^"]*\)".*/\1/p' /tmp/s3_http_body)
[ -n "$GID" ] || fail "create group: no id in response"
CONV="g:$GID"; CFILE="g_$GID.json"
echo "group=$GID conv=$CONV"

# 长连接客户端：stdin 由 process substitution 里的 sleep 保持打开（EOF 会让 imcli 退出），
# holder PID 落盘供 cleanup 精确击杀，避免 pipeline 残留 sleep 拖住 wait。
dev() { # name user gwaddr
  ./bin/imcli.exe -user "$2" -group "$GID" -password "$(pw "$2")" -addr "$3" -dir "$CACHE/$1" \
    < <(echo $BASHPID > "/tmp/s3_hold_$1.pid"; exec sleep 300) > "/tmp/s3_$1.log" 2>&1 &
  PIDS+=($!)
}
# 短连接发送：login → SYNC → 发一条 → EOF 退出（同步执行，约 3s）
send() { # name user marker
  (sleep 1; echo "$3"; sleep 2) | ./bin/imcli.exe -user "$2" -group "$GID" -password "$(pw "$2")" \
    -addr "$GW1" -dir "$CACHE/$1" > "/tmp/s3_$1.log" 2>&1
}
# 短连接只 SYNC 不收发：验证失权/解散后读权限
probe() { # name user
  (sleep 3) | ./bin/imcli.exe -user "$2" -group "$GID" -password "$(pw "$2")" \
    -addr "$GW1" -dir "$CACHE/$1" > "/tmp/s3_$1.log" 2>&1
}
cnt() { dbq "SELECT COUNT(*) FROM messages WHERE conv_id='$CONV' AND content='$1'"; }

# ---- 步骤 4：四台长连接设备，bob 双设备跨 gateway ----
dev bob1   bob   "$GW1"
dev bob2   bob   "$GW2"
dev carol1 carol "$GW2"
dev alice1 alice "$GW1"
sleep 2

# ---- 步骤 5：G1 alice 发送，全员在线收到，恰好落库 1 条 ----
send asend alice "$G1"
for d in bob1 bob2 carol1 alice1; do
  grep -q "$G1" "/tmp/s3_$d.log" || fail "G1: $d missed"
done
[ "$(cnt "$G1")" = "1" ] || fail "G1: db count != 1"

# ---- 步骤 6：邀请 dave（返回 added），dave1 SYNC 补到 G1；G2 dave 发送全员收到 ----
CODE=$(hcode -X POST "$AUTH/groups/$GID/members" -H "Authorization: Bearer $AT_ALICE" -d '{"uids":["dave"]}')
[ "$CODE" = "200" ] || fail "invite dave: want 200, got $CODE ($(cat /tmp/s3_http_body))"
grep -q '"added":1' /tmp/s3_http_body || fail "invite dave: want added=1, got $(cat /tmp/s3_http_body)"
dev dave1 dave "$GW1"
sleep 2
grep -q "$G1" /tmp/s3_dave1.log || fail "dave1: late join did not SYNC G1 history"
send dsend dave "$G2"
for d in alice1 bob1 bob2 carol1 dave1; do
  grep -q "$G2" "/tmp/s3_$d.log" || fail "G2: $d missed"
done
[ "$(cnt "$G2")" = "1" ] || fail "G2: db count != 1"

# ---- 步骤 7：踢 bob；G3 bob 双设备不收；短 bob 客户端 SYNC 失败（失权） ----
CODE=$(hcode -X DELETE "$AUTH/groups/$GID/members/bob" -H "Authorization: Bearer $AT_ALICE")
[ "$CODE" = "204" ] || fail "kick bob: want 204, got $CODE ($(cat /tmp/s3_http_body))"
send asend alice "$G3"
grep -q "$G3" /tmp/s3_bob1.log && fail "G3: kicked bob1 still received"
grep -q "$G3" /tmp/s3_bob2.log && fail "G3: kicked bob2 still received"
for d in alice1 carol1 dave1; do
  grep -q "$G3" "/tmp/s3_$d.log" || fail "G3: $d missed"
done
probe bshort bob
grep -q '同步失败' /tmp/s3_bshort.log || fail "kicked bob short client: SYNC should fail"
grep -q "$G3" /tmp/s3_bshort.log && fail "kicked bob short client saw G3"
[ "$(cnt "$G3")" = "1" ] || fail "G3: db count != 1"

# ---- 步骤 8：carol 退群；G4 carol1 不收；短 carol 客户端 SYNC 失败 ----
CODE=$(hcode -X POST "$AUTH/groups/$GID/leave" -H "Authorization: Bearer $AT_CAROL")
[ "$CODE" = "204" ] || fail "carol leave: want 204, got $CODE ($(cat /tmp/s3_http_body))"
send asend alice "$G4"
grep -q "$G4" /tmp/s3_carol1.log && fail "G4: left carol1 still received"
for d in alice1 dave1; do
  grep -q "$G4" "/tmp/s3_$d.log" || fail "G4: $d missed"
done
probe cshort carol
grep -q '同步失败' /tmp/s3_cshort.log || fail "left carol short client: SYNC should fail"
grep -q "$G4" /tmp/s3_cshort.log && fail "left carol short client saw G4"
[ "$(cnt "$G4")" = "1" ] || fail "G4: db count != 1"

# ---- 步骤 9：解散；G5 发送失败不入库；所有管理操作 409 group_dissolved ----
CODE=$(hcode -X POST "$AUTH/groups/$GID/disband" -H "Authorization: Bearer $AT_ALICE")
[ "$CODE" = "204" ] || fail "disband: want 204, got $CODE ($(cat /tmp/s3_http_body))"
send asend alice "$G5"
grep -q '消息发送失败' /tmp/s3_asend.log || fail "G5: send after disband should fail"
[ "$(cnt "$G5")" = "0" ] || fail "G5: dissolved send must not persist"
grep -q "$G5" /tmp/s3_alice1.log && fail "G5: alice1 received unpersisted message"
grep -q "$G5" /tmp/s3_dave1.log && fail "G5: dave1 received unpersisted message"

expect409() { # label curl-args...
  local label=$1; shift
  local code; code=$(hcode "$@")
  [ "$code" = "409" ] || fail "$label after disband: want 409, got $code ($(cat /tmp/s3_http_body))"
  grep -q '"error":"group_dissolved"' /tmp/s3_http_body || fail "$label: want group_dissolved, got $(cat /tmp/s3_http_body)"
}
expect409 rename  -X PATCH  "$AUTH/groups/$GID" -H "Authorization: Bearer $AT_ALICE" -d '{"name":"nope"}'
expect409 invite  -X POST   "$AUTH/groups/$GID/members" -H "Authorization: Bearer $AT_ALICE" -d '{"uids":["bob"]}'
expect409 kick    -X DELETE "$AUTH/groups/$GID/members/dave" -H "Authorization: Bearer $AT_ALICE"
expect409 leave   -X POST   "$AUTH/groups/$GID/leave" -H "Authorization: Bearer $AT_DAVE"
expect409 disband -X POST   "$AUTH/groups/$GID/disband" -H "Authorization: Bearer $AT_ALICE"

# ---- 步骤 10：解散不阻断读历史——短 dave 客户端 SYNC 看到 G4、看不到 G5 ----
probe dshort dave
grep -q '同步失败' /tmp/s3_dshort.log && fail "dissolved group: ex-member dave should still SYNC history"
grep -q "$G1" /tmp/s3_dshort.log || fail "dshort: history G1 missing"
grep -q "$G4" /tmp/s3_dshort.log || fail "dshort: history G4 missing"
grep -q "$G5" /tmp/s3_dshort.log && fail "dshort: saw unpersisted G5"

# ---- 步骤 11/12：终态断言（缓存真实布局 $CACHE/<device>/<uid>/g_<gid>.json） ----
for m in "$G1" "$G2" "$G3" "$G4"; do
  [ "$(cnt "$m")" = "1" ] || fail "final: marker '$m' count != 1"
done
[ "$(cnt "$G5")" = "0" ] || fail "final: G5 persisted"
ST=$(dbq "SELECT status FROM \`groups\` WHERE id='$GID'")
[ "$ST" = "1" ] || fail "final: groups.status '$ST' != 1"
for u in bob carol; do
  C=$(dbq "SELECT COUNT(*) FROM group_members WHERE group_id='$GID' AND uid='$u'")
  [ "$C" = "0" ] || fail "final: member $u row should be gone, got $C"
done
for u in alice dave; do
  C=$(dbq "SELECT COUNT(*) FROM group_members WHERE group_id='$GID' AND uid='$u'")
  [ "$C" = "1" ] || fail "final: member $u row should exist, got $C"
done
DBMAX=$(dbq "SELECT COALESCE(MAX(seq),0) FROM messages WHERE conv_id='$CONV'")
[ "$DBMAX" = "4" ] || fail "final: db max seq '$DBMAX' != 4 (G5 must not consume seq)"
for pair in alice1:alice dave1:dave; do
  d=${pair%%:*}; u=${pair##*:}
  F="$CACHE/$d/$u/$CFILE"
  [ -f "$F" ] || fail "final: cache file $F missing"
  WM=$(sed -n 's/.*"watermark":\([0-9]*\).*/\1/p' "$F")
  [ -n "$WM" ] && [ "$WM" = "$DBMAX" ] || fail "final: $d watermark '$WM' != db max '$DBMAX'"
done

cleanup
echo "SMOKE3 PASS: group=$GID cross-gw fanout + late-join history + kick/leave revoke + disband read-only, watermark=$DBMAX on alice1/dave1"

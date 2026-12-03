#!/bin/bash
# Starts this laptop's share of the 4-agent demo room and prints how to start each agent.
#   ./room.sh local            all 4 nodes on this laptop, and the agents page
#   ./room.sh a A_IP B_IP      laptop A: lead + storage, and the agents page
#   ./room.sh b A_IP B_IP      laptop B: api + frontend
# Stop: pkill -f ~/room/bin/agora
set -e
MODE=$1 A=$2 B=$3
# this script lives in agent/room of the Go module
HERE=$(cd "$(dirname "$0")" && pwd)
SRC=$(cd "$HERE/../.." && pwd)
ROOT=~/room BIN=~/room/bin
case $MODE in
  local) A=127.0.0.1 B=127.0.0.1 PORTS="9000 9001 9002 9003" MINE="lead storage api frontend" ;;
  a) PORTS="9000 9001 9000 9001" MINE="lead storage" ;;
  b) PORTS="9000 9001 9000 9001" MINE="api frontend" ;;
  *) sed -n 2,6p "$0"; exit 1 ;;
esac
[ -n "$A" ] && [ -n "$B" ] || { sed -n 2,6p "$0"; exit 1; }
set -- $PORTS
P_lead=$1 P_storage=$2 P_api=$3 P_frontend=$4
host() { case $1 in lead|storage) echo $A ;; *) echo $B ;; esac; }
addr() { eval echo "$(host $1):\$P_$1"; }
api() { eval echo "\$(( \$P_$1 - 9000 + 7070 ))"; }
ROOM=$(addr lead),$(addr storage),$(addr api),$(addr frontend)

# a room started earlier would hold the ports
pkill -f "$BIN/agora" 2>/dev/null && sleep 1
mkdir -p $BIN
(cd $SRC && go build -o $BIN/agora ./agent && go build -o $BIN/agorademo ./demo)
for n in $MINE; do
  D=$ROOT/$n
  rm -rf $D && mkdir -p $D/.claude
  cp $SRC/agent/AGENTS.md $D/ && cp $HERE/settings.json $D/.claude/
  ORCH=
  if [ $n = lead ]; then
    ORCH=-orch
    sed -e "s/STORAGE_ADDR/$(addr storage)/" -e "s/API_ADDR/$(addr api)/" -e "s/FRONTEND_ADDR/$(addr frontend)/" \
      $HERE/BRIEF.md > $D/BRIEF.md
    echo "You are the lead of an Agora room of four coding agents. Read AGENTS.md (the rules, plus the lead's duties) and BRIEF.md, then do the lead's job. Work fast: the whole project should take about three minutes." > $D/CLAUDE.md
  else
    echo "You are the $n specialist in an Agora room of four coding agents. Read AGENTS.md and follow it exactly: wait for the split, read PLAN.md, build only your part, then agora done. Work fast." > $D/CLAUDE.md
  fi
  $BIN/agora serve -addr $(addr $n) -room $ROOM $ORCH -dir $D -api 0.0.0.0:$(api $n) 2> $ROOT/$n.log &
  echo "node $n at $(addr $n), API on :$(api $n), log in $ROOT/$n.log"
done
if [ $MODE != b ]; then
  W=
  for n in lead storage api frontend; do W=$W,$n=http://$(host $n):$(api $n); done
  $BIN/agorademo -addr localhost:8080 -watch ${W#,} 2> $ROOT/page.log &
  echo "agents page on http://localhost:8080"
fi
echo
echo "Start one agent per node, each in its own terminal:"
for n in $MINE; do
  echo "  cd $ROOT/$n && PATH=$BIN:\$PATH AGORA_API=http://127.0.0.1:$(api $n) claude \"Start.\""
done

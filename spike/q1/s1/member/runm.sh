#!/bin/zsh
# runm.sh <module> <invariants> <workers 1|4> — one TLC run, niced, logged to s1model-out/member/
SP=/private/tmp/claude-501/-Users-floatdrop-github-com-floatdrop-grpcproc/4b0ddc2a-2a4a-4901-b298-37007e26ff17/scratchpad
Q=$SP/q1/tools/node_modules/.bin/quint
export JAVA_HOME="$(brew --prefix openjdk@21)/libexec/openjdk.jdk/Contents/Home"
export PATH="$JAVA_HOME/bin:$PATH"
cd $SP/s1member
out=$SP/s1model-out/member/tlc-$1-$2.txt
start=$(date +%s)
nice -n 19 $Q verify --backend tlc --main $1 --invariant $2 --tlc-config $SP/s1scripts/tlc$3.json --verbosity 3 sessions.qnt > $out 2>&1 &
pid=$!
killed=""
while kill -0 $pid 2>/dev/null; do
  if [ $(( $(date +%s) - start )) -gt 1200 ]; then
    pkill -f tlc2.TLC; pkill -f apalache; killed=" KILLED-at-20min"; break
  fi
  sleep 3
done
wait $pid; code=$?
end=$(date +%s)
echo "exit=$code wall=$((end-start))s workers=$3$killed" >> $out
summary=$(grep -E "distinct states found|depth of the complete|Invariant .* is violated|No error has been found|No violation|violation" $out | grep -v Progress | tr '\n' ' ')
last=$(grep Progress $out | tail -1 | cut -c1-200)
echo "$1 $2 w=$3 exit=$code wall=$((end-start))s$killed :: $summary || last progress: $last"
pkill -f apalache 2>/dev/null; true

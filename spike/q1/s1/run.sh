#!/bin/zsh
# run.sh <module> <invariant> <workers 1|14> — one TLC run, logged to s1model-out/tlc-<module>-<invariant>.txt
SP=/private/tmp/claude-501/-Users-floatdrop-github-com-floatdrop-grpcproc/4b0ddc2a-2a4a-4901-b298-37007e26ff17/scratchpad
Q=$SP/q1/tools/node_modules/.bin/quint
export JAVA_HOME="$(brew --prefix openjdk@21)/libexec/openjdk.jdk/Contents/Home"
export PATH="$JAVA_HOME/bin:$PATH"
cd $SP/s1model/spike/q1
out=$SP/s1model-out/tlc-$1-$2.txt
start=$(date +%s)
nice -n 19 $Q verify --backend tlc --main $1 --invariant $2 --tlc-config $SP/s1scripts/tlc$3.json --verbosity 3 sessions.qnt > $out 2>&1
code=$?
end=$(date +%s)
echo "exit=$code wall=$((end-start))s workers=$3" >> $out
summary=$(grep -E "distinct states found|depth of the complete|Invariant .* is violated|No error has been found|No violation|violation" $out | grep -v Progress | tr '\n' ' ')
echo "$1 $2 w=$3 exit=$code wall=$((end-start))s :: $summary"

#!/bin/bash
# run.sh tests|load. Every part prints a line that starts with RESULT.
P=pkg/usenet/fs/reader; W=$PWD; O=$(mktemp -d); rc=0
result() { echo "RESULT $*"; }
summary() { sed 's/\x1b\[[0-9;]*m//g' "$1" | grep -aE -- '--- FAIL|_test\.go:[0-9]+:|DATA RACE|^panic' | sort | uniq -c | sort -rn | head -15; }
control() { # name file perl-expression test
	perl -0pe "$3" "$P/$2" > "$O/$1.go"
	cmp -s "$P/$2" "$O/$1.go" && { result "control $1: NOT APPLIED"; rc=1; return; }
	echo "{\"Replace\":{\"$W/$P/$2\":\"$O/$1.go\"}}" > "$O/$1.json"
	go test -overlay "$O/$1.json" -run "$4" -timeout 100s ./$P > "$O/$1.log" 2>&1; local e=$?
	if grep -aq 'build failed' "$O/$1.log"; then result "control $1: BROKE THE BUILD"; rc=1
	elif [ $e = 0 ]; then result "control $1: PASSED, so its test proves nothing"; rc=1
	else result "control $1: fails as it should"; summary "$O/$1.log"; fi
}
if [ "$1" = all ]; then
	go vet ./... > "$O/vet.log" 2>&1 && result "vet, everything: ok" || { result "vet, everything: FAILED"; tail -5 "$O/vet.log"; rc=1; }
	for i in 1 2 3; do
		go test -count=1 ./... > "$O/all.log" 2>&1 && result "all tests, round $i: ok, $(grep -c '^ok' "$O/all.log") packages" || { result "all tests, round $i: FAILED"; summary "$O/all.log"; rc=1; }
	done
	go test -race -count=1 ./pkg/usenet/... ./internal/nntp/... > "$O/race.log" 2>&1 && result "race, usenet and nntp: ok" || { result "race, usenet and nntp: FAILED"; summary "$O/race.log"; rc=1; }
	exit $rc
fi
if [ "$1" = tests ]; then
	go vet ./$P && result "vet: ok" || { result "vet: FAILED"; exit 1; }
	go test -race -count=3 ./$P > "$O/race.log" 2>&1 && result "race, 3 rounds: ok" || { result "race: FAILED"; summary "$O/race.log"; rc=1; }
	control nolimit memory.go 's/overWindow = m\.used \+ size - windows/overWindow = min(0, m.used+size-windows)/' '^TestMemoryWindowHolds'
	control noroom fetcher.go 's/if admitted != nil && !sf\.cache\.roomUnused\(segIdx\)/if false \&\& !sf.cache.roomUnused(segIdx)/' '^TestLateReadAheadDownloadsNothingTwice'
	control noroom2 fetcher.go 's/if admitted != nil && !sf\.cache\.roomUnused\(segIdx\)/if false \&\& !sf.cache.roomUnused(segIdx)/' '^TestLateReadAheadNeedsItsRoom'
	control freebetween cache.go 's/if !w\.cache\.releasePartial \{/if !w.cache.releasePartial \&\& w.cache.memory == nil {/' '^TestRetryKeepsItsRoom'
	control nodiscard fetcher.go 's/\t\tsf\.cache\.discardPartial\(segIdx\)\n//' '^TestFailedDownloadLeavesNoMemory'
	control noretry fetcher.go 's/if errors\.Is\(err, errReadAheadDropped\) \|\| err == nil/if err == nil/' '^TestReaderOutlives'
	control nojoincheck fetcher.go 's/ \|\| err == nil && sf\.cache\.GetState\(segIdx\) != StateOnDisk \{/ {/' '^TestJoinedDownload'
	control onlywait reader.go 's/sr\.fetcher\.EnsureSegments\(ctx, segIdx, segIdx\)/sr.cache.WaitForSegment(ctx, segIdx)/' '^TestReadFetchesASegment'
	control nooverdraft memory.go 's/\|\| nothingLeft \{/|| nothingLeft || true {/' '^TestPausedStream'
	# The whole package again and again beside other packages, like the release run.
	go test -c -o "$O/reader.test" ./$P; go test -c -o "$O/parser.test" ./pkg/usenet/parser; go test -c -o "$O/manager.test" ./pkg/manager
	end=$((SECONDS + 720))
	(cd pkg/usenet/parser && while ((SECONDS < end)); do timeout 120 "$O/parser.test" > /dev/null 2>&1; done) &
	(cd pkg/manager && while ((SECONDS < end)); do timeout 120 "$O/manager.test" > /dev/null 2>&1; done) &
	for i in 1 2 3; do
		(cd $P && n=0 && while ((SECONDS < end)); do timeout 300 "$O/reader.test" -test.run 'Memory|Reader|ReadAhead|Stream|Idle|Paused|Retry|Late|Joined|GivenUp' 2>&1; echo "ROUND exit $?"; done > "$O/again.$i.log") &
	done
	wait
	cat "$O"/again.?.log > "$O/again.log"
	result "beside other packages: $(grep -a '^ROUND' "$O/again.log" | sort | uniq -c | tr -s ' ' | paste -sd,)"; summary "$O/again.log"
	[ -z "$(grep -a '^ROUND' "$O/again.log" | grep -v 'exit 0$')" ] || rc=1
else
	perl -pe 's/^(\s*)(m\.pool\.used \+= size)$/$1$2; probePeak(m.pool)/' $P/memory.go > "$O/memory.go"
	[ "$(grep -c 'probePeak(m.pool)' "$O/memory.go")" = 2 ] || { result "marker missing"; exit 1; }
	cp .github/probe/load_test.go.txt "$O/load_test.go"
	echo "{\"Replace\":{\"$W/$P/memory.go\":\"$O/memory.go\",\"$W/$P/load_test.go\":\"$O/load_test.go\"}}" > "$O/load.json"
	go test -c -overlay "$O/load.json" -o "$O/load.test" ./$P && go test -c -race -overlay "$O/load.json" -o "$O/race.test" ./$P || { result "build: FAILED"; exit 1; }
	cd $P || exit 1
	go() { local n=$1; shift; timeout 900 "$@" -test.v > "$O/$n.log" 2>&1; echo $? > "$O/$n.exit"; }
	if [ "$1" = starved ]; then # as on a machine with a load of 13 per core; $2 = nice level of the others
		go() { local n=$1; shift; timeout 1500 nice -n 19 "$@" -test.v > "$O/$n.log" 2>&1; echo $? > "$O/$n.exit"; }
		others=(); for ((i = 0; i < 12 * $(nproc); i++)); do nice -n "$2" bash -c 'while :; do :; done' & others+=($!); done
		go served "$O/load.test" -test.run '^TestServed' -test.count 3 -test.cpu 1,4 & p1=$!
		go seeks "$O/load.test" -test.run '^TestLoad' -test.count 2 -test.cpu 1,2,4 & p2=$!
		go race "$O/race.test" -test.run '^TestLoad' -test.count 1 -test.cpu 1,2 & p3=$!
		wait $p1 $p2 $p3; result "load average: $(cut -d' ' -f1-3 /proc/loadavg)"; kill "${others[@]}"
		for n in served seeks race; do
			result "$n: exit $(cat "$O/$n.exit"), $(grep -ac -- '--- PASS' "$O/$n.log") passed, $(grep -ac -- '--- FAIL' "$O/$n.log") failed, over 10 s: $(grep -ac '^STUCK ' "$O/$n.log"), of these ended: $(grep -ac 'ended after' "$O/$n.log")"
		done
		grep -ah 'ended after' "$O"/*.log | sed 's/^/RESULT /'
		grep -ahoE 'PEAK .*' "$O"/*.log | sort | uniq -c | sed 's/^/RESULT /'
		grep -ahE 'OVER|LEAK|DATA RACE|read: |^panic|wrong bytes' "$O"/*.log | sort | uniq -c | sed 's/^/RESULT MISS /'
		sed -n '/^STUCKSTACKS/,/^STUCKEND/p' "$O"/*.log
		exit 0
	fi
	go load1 "$O/load.test" -test.run '^TestLoad' -test.count 25 -test.cpu 1,2,4 &
	go load2 "$O/load.test" -test.run '^TestLoad' -test.count 25 -test.cpu 1,2,4 &
	go race "$O/race.test" -test.run '^TestLoad' -test.count 6 -test.cpu 1,2,4 &
	go served "$O/load.test" -test.run '^TestServed' -test.count 3 -test.cpu 1,4 &
	wait
	for n in load1 load2 race served; do
		result "$n: exit $(cat "$O/$n.exit"), $(grep -ac -- '--- PASS' "$O/$n.log") passed, $(grep -ac -- '--- FAIL' "$O/$n.log") failed"
		[ "$(cat "$O/$n.exit")" = 0 ] || rc=1
	done
	grep -ahoE '(PEAK|OPEN|SERVED) .*' "$O"/*.log | sort | uniq -c | sed 's/^/RESULT /'
	grep -ahE '^STUCK(INFO)? ' "$O"/*.log | sed 's/^/RESULT /'
	sed -n '/^STUCKSTACKS/,/^STUCKEND/p' "$O"/*.log
	grep -ahE 'OVER|LEAK|DATA RACE|read: |^panic|wrong bytes' "$O"/*.log | sort | uniq -c | sort -rn | head -20 | sed 's/^/RESULT MISS /'
fi
exit $rc

// Command mvccdemo runs the isolation scenarios from the tests as a visible
// script, and benchmarks concurrent transactions.
//
// The scenarios are the interesting part: each one interleaves two transactions
// and prints what each of them sees, so the difference between "snapshot
// isolation" and "serializable" is something you can read rather than something
// you have to trust.
package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Amritheshmt22/mvcc-store/internal/mvcc"
)

func main() {
	bench := flag.Bool("bench", false, "run the concurrency benchmark instead of the scenarios")
	workers := flag.Int("workers", 8, "benchmark workers")
	seconds := flag.Int("seconds", 2, "benchmark duration")
	flag.Parse()

	if *bench {
		runBench(*workers, *seconds)
		return
	}
	runScenarios()
}

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func runScenarios() {
	fmt.Println("MVCC store: isolation scenarios")
	fmt.Println("===============================")

	// 1. Dirty read
	fmt.Println("\n1. A transaction cannot read uncommitted writes")
	s := mvcc.New()
	writer := s.Begin()
	must(writer.Set("balance", []byte("1000")))
	reader := s.Begin()
	_, found, err := reader.Get("balance")
	must(err)
	fmt.Printf("   writer sets balance=1000 (not committed)\n")
	fmt.Printf("   reader sees the key: %v\n", found)
	must(writer.Commit())
	value, _, err := reader.Get("balance")
	must(err)
	fmt.Printf("   after the writer commits, the same reader still sees: %q (its snapshot is older)\n", value)
	reader.Rollback()

	// 2. Repeatable read
	fmt.Println("\n2. Repeating a read inside one transaction gives the same answer")
	s = mvcc.New()
	seed := s.Begin()
	must(seed.Set("counter", []byte("1")))
	must(seed.Commit())
	reader = s.Begin()
	first, _, _ := reader.Get("counter")
	updater := s.Begin()
	must(updater.Set("counter", []byte("2")))
	must(updater.Commit())
	second, _, _ := reader.Get("counter")
	fmt.Printf("   reader sees %q, someone commits 2, reader sees %q\n", first, second)
	fresh := s.Begin()
	latest, _, _ := fresh.Get("counter")
	fmt.Printf("   a new transaction sees %q\n", latest)
	reader.Rollback()
	fresh.Rollback()

	// 3. Lost update
	fmt.Println("\n3. Two transactions writing the same key: one loses, and is told")
	s = mvcc.New()
	seed = s.Begin()
	must(seed.Set("count", []byte("1")))
	must(seed.Commit())
	firstTx := s.Begin()
	secondTx := s.Begin()
	v1, _, _ := firstTx.Get("count")
	v2, _, _ := secondTx.Get("count")
	fmt.Printf("   both read %q and both write 2\n", v1)
	_ = v2
	must(firstTx.Set("count", []byte("2")))
	must(secondTx.Set("count", []byte("2")))
	fmt.Printf("   first commits: %v\n", firstTx.Commit())
	err = secondTx.Commit()
	fmt.Printf("   second commits: %v\n", err)
	var conflict *mvcc.Conflict
	if errors.As(err, &conflict) {
		fmt.Printf("   -> a conflict on %q, so no update is silently lost\n", conflict.Key)
	}
	secondTx.Rollback()

	// 4. Write skew, both modes
	fmt.Println("\n4. Write skew: two doctors on call, at least one must stay")
	runWriteSkew("snapshot isolation", false)
	runWriteSkew("serializable", true)

	fmt.Println("\nThe difference in step 4 is the whole argument for serializable mode:")
	fmt.Println("snapshot isolation checks what you write, serializable also checks what you read.")
}

func runWriteSkew(label string, serializable bool) {
	s := mvcc.New()
	s.Serializable = serializable
	seed := s.Begin()
	must(seed.Set("doctor:alice", []byte("on-call")))
	must(seed.Set("doctor:bob", []byte("on-call")))
	must(seed.Commit())

	alice := s.Begin()
	bob := s.Begin()
	_, _, _ = alice.Get("doctor:bob")
	_, _, _ = bob.Get("doctor:alice")
	must(alice.Set("doctor:alice", []byte("off")))
	must(bob.Set("doctor:bob", []byte("off")))

	errAlice := alice.Commit()
	errBob := bob.Commit()
	bob.Rollback()

	check := s.Begin()
	onCall := 0
	for _, key := range []string{"doctor:alice", "doctor:bob"} {
		if v, _, _ := check.Get(key); string(v) == "on-call" {
			onCall++
		}
	}
	check.Rollback()

	fmt.Printf("   %-20s alice=%v bob=%v on-call=%d\n", label, short(errAlice), short(errBob), onCall)
}

func short(err error) string {
	if err == nil {
		return "committed"
	}
	return "conflict"
}

func runBench(workers, seconds int) {
	fmt.Printf("benchmark: %d workers, %ds, read-modify-write on one hot key\n", workers, seconds)

	for _, mode := range []struct {
		name         string
		serializable bool
	}{{"snapshot isolation", false}, {"serializable", true}} {
		s := mvcc.New()
		s.Serializable = mode.serializable
		tx := s.Begin()
		must(tx.Set("count", []byte("0")))
		must(tx.Commit())

		var commits, conflicts atomic.Int64
		deadline := time.Now().Add(time.Duration(seconds) * time.Second)
		var wg sync.WaitGroup

		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for time.Now().Before(deadline) {
					err := s.Update("count", func(old []byte, found bool) []byte {
						n := 0
						fmt.Sscanf(string(old), "%d", &n)
						return []byte(fmt.Sprintf("%d", n+1))
					})
					if err != nil {
						conflicts.Add(1)
						continue
					}
					commits.Add(1)
				}
			}()
		}
		wg.Wait()

		check := s.Begin()
		final, _, _ := check.Get("count")
		check.Rollback()

		total := commits.Load() + conflicts.Load()
		fmt.Printf("  %-20s commits=%-6d conflicts=%-6d abort-rate=%.1f%%  final-count=%s\n",
			mode.name, commits.Load(), conflicts.Load(),
			100*float64(conflicts.Load())/float64(total), final)
	}

	fmt.Println("\nEvery committed increment is in the final count: that is what")
	fmt.Println("conflict detection buys over a lock-free last-writer-wins store.")
}

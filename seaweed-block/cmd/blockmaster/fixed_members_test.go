package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
	"github.com/seaweedfs/seaweed-block/internal/weedtest"
)

// A start whose cluster spec puts other replicas under an existing line ends
// with exit 1 and has written no volume, node or placement.
func TestAClusterSpecWithOtherReplicasEndsTheStart(t *testing.T) {
	for name, c := range map[string]struct {
		recorded string // the third server in the placement record, or no record
		torn     bool   // the record of the line cannot be read
		exit     int
	}{"another server": {"s4", false, 1}, "no record of them": {"", false, 1}, "the same": {"s3", false, -1},
		"no record, torn line": {"", true, 1}, "the same, torn line": {"s3", true, -1}} {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			lines, err := authority.NewFileAuthorityStore(filepath.Join(root, "authority"))
			if err != nil {
				t.Fatal(err)
			}
			if err := lines.Put(authority.DurableRecord{VolumeID: "v", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1, WriteSeq: 1,
				DataAddr: "127.0.0.1:19101", CtrlAddr: "127.0.0.1:19201"}); err != nil {
				t.Fatal(err)
			}
			if err := lines.Close(); err != nil {
				t.Fatal(err)
			}
			if c.torn {
				if err := os.WriteFile(filepath.Join(root, "authority", "v.v3auth.json"), []byte("{"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			placements := filepath.Join(root, "lifecycle", "placements")
			store, err := lifecycle.OpenPlacementIntentStore(placements)
			if err != nil {
				t.Fatal(err)
			}
			if c.recorded != "" {
				plan := lifecycle.PlacementPlan{VolumeID: "v", DesiredRF: 3}
				for i, server := range []string{"s1", "s2", c.recorded} {
					plan.Candidates = append(plan.Candidates, lifecycle.PlacementCandidate{VolumeID: "v", ServerID: server,
						ReplicaID: fmt.Sprintf("r%d", i+1), Source: lifecycle.PlacementSourceExistingReplica})
				}
				if _, err := store.ApplyPlan(plan); err != nil {
					t.Fatal(err)
				}
			}
			spec := "nodes:\n"
			for i := 1; i <= 3; i++ {
				spec += fmt.Sprintf("  - {server_id: s%d, data_addr: '127.0.0.1:1910%d', ctrl_addr: '127.0.0.1:1920%d'}\n", i, i, i)
			}
			spec += "volumes:\n  - id: v\n    size_bytes: 1048576\n    replication_factor: 3\n    placements:\n"
			for i := 1; i <= 3; i++ {
				spec += fmt.Sprintf("      - {server_id: s%d, replica_id: r%d, source: existing_replica}\n", i, i)
			}
			file := filepath.Join(root, "spec.yaml")
			if err := os.WriteFile(file, []byte(spec), 0o600); err != nil {
				t.Fatal(err)
			}
			records := func() string {
				var out []string
				for _, kind := range []string{"volumes", "nodes", "placements"} {
					found, _ := filepath.Glob(filepath.Join(root, "lifecycle", kind, "*.json"))
					for _, f := range found {
						raw, _ := os.ReadFile(f)
						out = append(out, kind+" "+string(raw))
					}
				}
				return strings.Join(out, "\n")
			}
			before := records()
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestGuardHelperProcess$", "-test.timeout=18s")
			cmd.Env = append(os.Environ(), guardHelperEnv+"="+strings.Join([]string{"--listen", net.JoinHostPort("127.0.0.1", strconv.Itoa(weedtest.PickPair(t, map[int]bool{}, "blockmaster"))), "--authority-store", filepath.Join(root, "authority"),
				"--lifecycle-store", filepath.Join(root, "lifecycle"), "--cluster-spec", file, "--expected-slots-per-volume", "3", "--lifecycle-product-loop-interval", "1s", "--t0-print-ready"}, guardHelperSep))
			if c.exit == -1 { // it serves: its ready line ends the wait
				out, err := cmd.StdoutPipe()
				if err != nil {
					t.Fatal(err)
				}
				if err := cmd.Start(); err != nil {
					t.Fatal(err)
				}
				b := make([]byte, 512)
				n, _ := out.Read(b)
				cancel()
				_ = cmd.Wait()
				if !strings.Contains(string(b[:n]), "listening") {
					t.Fatalf("the same replicas are refused: %q", b[:n])
				}
				return
			}
			out, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != c.exit || !strings.Contains(string(out), "volume v ") {
				t.Fatalf("start: %v; want exit %d and the volume's name\n%s", err, c.exit, out)
			}
			if after := records(); after != before {
				t.Fatalf("written before the refusal:\n%s\nbefore:\n%s", after, before)
			}
		})
	}
}

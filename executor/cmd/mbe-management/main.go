package main

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"os/signal"
	"syscall"

	"metaverse-chainlab/executor/v6/management"
)

func main() {
	mode := flag.String("mode", "", "node or verify")
	config := flag.String("config", "", "public candidate configuration JSON")
	listen := flag.String("listen", "127.0.0.1:0", "loopback address for candidate RPC")
	ready := flag.String("ready", "", "optional path for bound listen address")
	lease := flag.String("lease", "", "optional supervisor heartbeat path")
	genesis := flag.String("genesis", "", "pinned management genesis JSON")
	evidence := flag.String("evidence", "", "captured management evidence JSON")
	out := flag.String("out", "", "verification result JSON, default stdout")
	flag.Parse()
	var err error
	switch *mode {
	case "node":
		err = runNode(*config, *listen, *ready, *lease)
	case "verify":
		err = verify(*genesis, *evidence, *out)
	default:
		err = errors.New("select --mode node or --mode verify")
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func readJSON(path string, value any) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	dec := json.NewDecoder(io.LimitReader(f, 64<<20))
	dec.DisallowUnknownFields()
	if err := dec.Decode(value); err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		return fmt.Errorf("%s: unexpected trailing content", path)
	}
	return nil
}

func runNode(path, address, ready, lease string) error {
	var config management.NodeConfig
	if err := readJSON(path, &config); err != nil {
		return err
	}
	private, err := base64.StdEncoding.DecodeString(os.Getenv("MBE_MANAGEMENT_PRIVATE_KEY"))
	_ = os.Unsetenv("MBE_MANAGEMENT_PRIVATE_KEY")
	if err != nil || len(private) != ed25519.PrivateKeySize {
		return errors.New("missing or invalid MBE_MANAGEMENT_PRIVATE_KEY")
	}
	config.PrivateKey = ed25519.PrivateKey(private)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if lease != "" {
		var cancel context.CancelCauseFunc
		ctx, cancel, err = watchLease(ctx, lease, supervisorLeaseTTL, supervisorLeasePoll)
		if err != nil {
			return err
		}
		defer cancel(nil)
	}
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return err
	}
	ip, err := netip.ParseAddr(host)
	if err != nil || !ip.IsLoopback() {
		return errors.New("management service requires a loopback address")
	}
	l, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}
	defer l.Close()
	var readyInfo os.FileInfo
	defer func() {
		if readyInfo != nil {
			info, err := os.Lstat(ready)
			if err == nil && os.SameFile(info, readyInfo) {
				_ = os.Remove(ready)
			}
		}
	}()
	if ready != "" {
		config.OnReady = func(address net.Addr) error {
			file, err := os.OpenFile(ready, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
			if err != nil {
				return err
			}
			readyInfo, err = file.Stat()
			if err == nil {
				_, err = fmt.Fprintln(file, address)
			}
			return errors.Join(err, file.Close())
		}
	}
	if err := management.Serve(ctx, l, config); err != nil {
		return err
	}
	if cause := context.Cause(ctx); cause != nil && !errors.Is(cause, context.Canceled) {
		return cause
	}
	return nil
}

func verify(genesisPath, evidencePath, outPath string) error {
	var genesis management.Genesis
	if err := readJSON(genesisPath, &genesis); err != nil {
		return err
	}
	var evidence management.Evidence
	if err := readJSON(evidencePath, &evidence); err != nil {
		return err
	}
	result, err := management.VerifyEvidence(genesis, evidence)
	if err != nil {
		return err
	}
	if outPath == "" {
		return json.NewEncoder(os.Stdout).Encode(result)
	}
	data, err := json.MarshalIndent(result, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(outPath, append(data, '\n'), 0600)
}

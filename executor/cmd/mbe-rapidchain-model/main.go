// Command mbe-rapidchain-model runs an offline frozen RapidChain plan.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"

	"metaverse-chainlab/executor/v6/management/rapidchain"
)

func main() {
	input := flag.String("input", "", "frozen JSON inputs")
	watch := flag.Bool("watch-parent-stdin", false, "exit when the supervising process closes stdin")
	flag.Parse()
	if *watch {
		go func() {
			_, _ = io.Copy(io.Discard, os.Stdin)
			os.Exit(1)
		}()
	}
	if err := run(*input, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
}

func run(path string, out io.Writer) error {
	if path == "" {
		return fmt.Errorf("-input is required")
	}
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if info.Size() > 65536 {
		return fmt.Errorf("input exceeds 65536 bytes")
	}
	reader := json.NewDecoder(file)
	reader.DisallowUnknownFields()
	var request rapidchain.Request
	if err := reader.Decode(&request); err != nil {
		return err
	}
	if err := reader.Decode(new(any)); err != io.EOF {
		return fmt.Errorf("expected exactly one JSON request")
	}
	result, err := rapidchain.Run(request)
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(result)
}

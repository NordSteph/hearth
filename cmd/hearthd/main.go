// Command hearthd is the Hearth daemon gateway.
package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/NordSteph/hearth/internal/config"
)

// version is overridden at build time; "dev" for local builds.
var version = "dev"

func main() {
	showVersion := flag.Bool("version", false, "print version and exit")
	dataDir := flag.String("data-dir", "", "data directory (default %APPDATA%\\Hearth)")
	flag.Parse()

	if *showVersion {
		fmt.Println("hearth", version)
		return
	}

	if *dataDir != "" {
		if err := os.Setenv("HEARTH_DATA_DIR", *dataDir); err != nil {
			fmt.Fprintln(os.Stderr, "hearthd:", err)
			os.Exit(1)
		}
	}

	cfg, err := config.Load()
	if err != nil {
		fmt.Fprintln(os.Stderr, "hearthd:", err)
		os.Exit(1)
	}
	_ = cfg // daemon not implemented yet; config is loaded and validated

	fmt.Fprintln(os.Stderr, "daemon not implemented yet")
	os.Exit(0)
}
